#include <algorithm>
#include <cstdio>
#include <exception>
#include <map>
#include <mutex>
#include <shared_mutex>
#include "external_store_plugin.h"
#include "kv_client.h"

namespace {

int32_t Code(const kv::Status& status)
{
    using Code = kv::StatusCode;
    switch (status.code) {
        case Code::OK:
        case Code::ENTRY_KEY_EXIST: return MC_STORE_OK;
        case Code::ENTRY_KEY_NOT_FOUND:
        case Code::ENTRY_KEY_NOT_EXIST:
        case Code::ENTRY_DATA_NOT_EXIST:
        case Code::CQE_KEY_NOT_EXIST: return MC_STORE_MISSING;
        case Code::INVALID_ARGUMENT:
        case Code::BUFFER_NOT_REGISTERED:
        case Code::TASK_NOT_FOUND:
        case Code::CQE_INVALID_FIELD_IN_COMMAND: return MC_STORE_INVALID;
        case Code::UNSUPPORTED:
        case Code::BUFFER_NOT_SUPPORTED:
        case Code::CQE_INVALID_COMMAND_OPCODE: return MC_STORE_UNSUPPORTED;
        case Code::NOT_INITIALIZED:
        case Code::RESOURCE_BUSY:
        case Code::CQE_RESOURCE_BUSY: return MC_STORE_UNAVAILABLE;
        case Code::INTERNAL_ERROR:
        case Code::CQE_INTERNAL_ERROR: return MC_STORE_INTERNAL;
        default: return MC_STORE_IO_ERROR;
    }
}

struct Backend {
    std::unique_ptr<kv::KvClient> client;
    kv::IoOptions options;
    std::shared_mutex mutex;
    std::map<uintptr_t, kv::RegisteredMemory> regions;
};
struct Entry {
    size_t object;
    size_t length;
};
struct Task {
    kv::TaskId id = kv::kInvalidTaskId;
    uint32_t op;
    std::vector<Entry> entries;
    std::vector<mc_store_result> results;
};

template <class F>
int32_t Call(F&& fn) noexcept
{
    try {
        return fn();
    } catch (...) {
        return MC_STORE_INTERNAL;
    }
}

int32_t Create(mc_store_string tenant, const char* configPath, void** instance, char* error,
               size_t capacity) noexcept
{
    if (!instance) return MC_STORE_INVALID;
    *instance = nullptr;
    try {
        if (!tenant.data) return MC_STORE_INVALID;
        if (!configPath || !*configPath) {
            if (error && capacity) std::snprintf(error, capacity, "KVClient requires config_path");
            return MC_STORE_INVALID;
        }
        kv::KvClientConfig config;
        auto status = kv::KvClientConfig::LoadFromFile(configPath, config);
        if (status.ok()) {
            auto client = kv::CreateKvClient();
            status = client->Init(config);
            if (status.ok()) {
                auto backend = std::make_unique<Backend>();
                backend->client = std::move(client);
                backend->options.kvns.assign(tenant.data, tenant.size);
                *instance = backend.release();
                return MC_STORE_OK;
            }
        }
        if (error && capacity) std::snprintf(error, capacity, "%s", status.message.c_str());
        return Code(status);
    } catch (const std::exception& e) {
        if (error && capacity) std::snprintf(error, capacity, "%s", e.what());
        return MC_STORE_INTERNAL;
    } catch (...) {
        return MC_STORE_INTERNAL;
    }
}

int32_t Destroy(void* instance) noexcept
{
    return Call([&] {
        std::unique_ptr<Backend> owner(static_cast<Backend*>(instance));
        return owner ? Code(owner->client->Shutdown()) : int32_t(MC_STORE_OK);
    });
}

int32_t Register(void* instance, void* addr, size_t size, uint32_t kind, int32_t device) noexcept
{
    return Call([&]() -> int32_t {
        if ((kind != MC_STORE_DEVICE && kind != MC_STORE_HOST) || !addr || !size)
            return MC_STORE_INVALID;
        auto& backend = *static_cast<Backend*>(instance);
        const auto base = reinterpret_cast<uintptr_t>(addr);
        std::lock_guard lock(backend.mutex);
        auto [it, inserted] = backend.regions.try_emplace(base);
        if (!inserted) return MC_STORE_INVALID;
        std::vector<kv::RegisteredMemory> registered;
        const bool isDevice = kind == MC_STORE_DEVICE;
        const kv::MemoryRegion region{isDevice ? kv::MemoryType::DEVICE : kv::MemoryType::HOST,
                                      base, size, isDevice ? device : -1};
        kv::Status status;
        try {
            status = backend.client->RegisterRegions({region}, registered);
        } catch (...) {
            backend.regions.erase(it);
            throw;
        }
        if (!status.ok() || registered.empty()) {
            backend.regions.erase(it);
            return status.ok() ? MC_STORE_UNAVAILABLE : Code(status);
        }
        it->second = registered.front();
        return MC_STORE_OK;
    });
}

int32_t Unregister(void* instance, void* addr) noexcept
{
    return Call([&]() -> int32_t {
        auto& backend = *static_cast<Backend*>(instance);
        std::lock_guard lock(backend.mutex);
        const auto it = backend.regions.find(reinterpret_cast<uintptr_t>(addr));
        if (it == backend.regions.end()) return MC_STORE_OK;
        auto status = backend.client->UnregisterRegions({it->second.handle});
        if (status.ok()) backend.regions.erase(it);
        return Code(status);
    });
}

int32_t AppendObject(Backend& backend, const mc_store_object& object, size_t index, Task& task,
                     std::vector<kv::KVBuffer>& buffers)
{
    if (!object.slice_count || !object.slices) return MC_STORE_INVALID;
    const bool range = task.op == MC_STORE_PUT_RANGES || task.op == MC_STORE_GET_RANGES;
    const bool read = task.op == MC_STORE_GET || task.op == MC_STORE_GET_RANGES;
    auto key = kv::CacheKey::FromString(std::string(object.key.data, object.key.size));
    const size_t start = buffers.size();
    uint64_t offset = 0;
    for (size_t j = 0; j < object.slice_count; ++j) {
        const auto& slice = object.slices[j];
        if (!slice.size) continue;
        if (range) offset = slice.object_offset;
        if (slice.size > UINT32_MAX || offset > UINT32_MAX) return MC_STORE_UNSUPPORTED;
        const auto addr = reinterpret_cast<uintptr_t>(slice.data);
        auto it = backend.regions.upper_bound(addr);
        if (it == backend.regions.begin()) return MC_STORE_INVALID;
        --it;
        const auto& registered = it->second;
        auto delta = addr - it->first;
        if (delta > registered.region.size || slice.size > registered.region.size - delta)
            return MC_STORE_INVALID;
        auto& buffer = buffers.emplace_back();
        buffer.key = key;
        buffer.buffer = {registered.region, registered.handle};
        buffer.buffer.region.addr = addr;
        buffer.buffer.region.size = slice.size;
        buffer.offset = static_cast<uint32_t>(offset);
        task.entries.push_back({index, slice.size});
        offset += slice.size;
    }
    return read || buffers.size() != start ? MC_STORE_OK : MC_STORE_INVALID;
}

int32_t Submit(void* instance, uint32_t op, const mc_store_object* objects, size_t count,
               void** handle) noexcept
{
    return Call([&]() -> int32_t {
        if (!handle || (count && !objects)) return MC_STORE_INVALID;
        *handle = nullptr;
        if (op > MC_STORE_REMOVE) return MC_STORE_UNSUPPORTED;
        auto& backend = *static_cast<Backend*>(instance);
        auto task = std::make_unique<Task>();
        task->op = op;
        task->results.resize(count);
        kv::Status status;
        if (op == MC_STORE_EXISTS || op == MC_STORE_REMOVE) {
            std::vector<kv::CacheKey> keys;
            keys.reserve(count);
            for (size_t i = 0; i < count; ++i) {
                keys.push_back(kv::CacheKey::FromString(
                    std::string(objects[i].key.data, objects[i].key.size)));
                task->entries.push_back({i, 0});
            }
            if (count)
                status = op == MC_STORE_EXISTS
                             ? backend.client->QueryAsync(keys, task->id, backend.options)
                             : backend.client->DeleteAsync(keys, task->id, backend.options);
        } else {
            std::vector<kv::KVBuffer> buffers;
            std::shared_lock lock(backend.mutex);
            for (size_t i = 0; i < count; ++i) {
                const size_t start = buffers.size();
                auto& result = task->results[i];
                result.status = AppendObject(backend, objects[i], i, *task, buffers);
                if (result.status != MC_STORE_OK) {
                    buffers.resize(start);
                    task->entries.resize(start);
                }
            }
            if (!buffers.empty()) {
                const bool read = op == MC_STORE_GET || op == MC_STORE_GET_RANGES;
                status = read ? backend.client->LoadAsync(buffers, task->id, backend.options)
                              : backend.client->StoreAsync(buffers, task->id, backend.options);
            }
        }
        if (!status.ok()) return Code(status);
        *handle = task.release();
        return MC_STORE_OK;
    });
}

int32_t Wait(void* instance, void* handle, mc_store_result* results, size_t count) noexcept
{
    return Call([&]() -> int32_t {
        std::unique_ptr<Task> task(static_cast<Task*>(handle));
        auto& backend = *static_cast<Backend*>(instance);
        kv::TaskResult completed;
        kv::Status status;
        if (task->id) status = backend.client->Wait(task->id, 0, completed);
        if (count != task->results.size() || (count && !results)) return MC_STORE_INVALID;
        const bool perEntry = status.ok() || status.code == kv::StatusCode::PARTIAL_FAILED;
        if (perEntry && completed.entryStatus.size() != task->entries.size())
            return MC_STORE_INTERNAL;
        for (size_t i = 0; i < task->entries.size(); ++i) {
            const auto& entry = task->entries[i];
            const auto& raw = perEntry ? completed.entryStatus[i] : status;
            auto& result = task->results[entry.object];
            if (result.status != MC_STORE_OK) continue;
            // Query reports presence only for an explicit ENTRY_KEY_EXIST.
            result.status = task->op == MC_STORE_EXISTS && raw.code == kv::StatusCode::OK
                                ? MC_STORE_MISSING
                                : Code(raw);
            if (result.status != MC_STORE_OK) continue;
            if (task->op == MC_STORE_EXISTS && completed.queryResult &&
                i < completed.queryResult->valueSizes.size()) {
                result.actual_size = completed.queryResult->valueSizes[i];
            } else if (task->op == MC_STORE_GET || task->op == MC_STORE_GET_RANGES) {
                result.actual_size += entry.length;
            }
        }
        std::copy(task->results.begin(), task->results.end(), results);
        return MC_STORE_OK;
    });
}
const mc_store_plugin api{"kvclient/1.0.0", Create, Destroy, Register, Unregister, Submit, Wait};
}  // namespace

extern "C" const mc_store_plugin* mooncake_external_store_get_api(void) { return &api; }
