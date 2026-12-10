#include "eviction/offloading_reclaimer.h"

#include <glog/logging.h>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <mutex>
#include <system_error>
#include <string>
#include <unordered_set>
#include <utility>

#include "object_runtime_state.h"

namespace mooncake {
namespace eviction {
namespace {
struct ExperimentalSkipOffloadRegistry {
    std::mutex mutex;
    std::filesystem::file_time_type last_write_time{};
    uintmax_t last_size{0};
    bool initialized{false};
    std::unordered_set<std::string> active_keys;
    std::unordered_set<std::string> cancelled_keys;

    void Refresh() {
        const char* path =
            std::getenv("MOONCAKE_EXPERIMENTAL_SKIP_OFFLOAD_KEYS_FILE");
        if (path == nullptr || *path == '\0') {
            active_keys.clear();
            initialized = true;
            return;
        }
        std::error_code error;
        const auto write_time = std::filesystem::last_write_time(path, error);
        if (error) return;
        const auto size = std::filesystem::file_size(path, error);
        if (error) return;
        if (initialized && write_time == last_write_time && size == last_size) {
            return;
        }
        // Experimental (2026-12-09): the mark file is append-only during a
        // run. Read only what was appended, up to the last complete line, so
        // a large mark set is not re-parsed on every eviction.
        if (initialized && size > last_size) {
            std::ifstream tail(path, std::ios::binary);
            if (!tail) return;
            tail.seekg(static_cast<std::streamoff>(last_size));
            std::string chunk(static_cast<size_t>(size - last_size), '\0');
            tail.read(chunk.data(), static_cast<std::streamsize>(chunk.size()));
            chunk.resize(static_cast<size_t>(tail.gcount()));
            const auto end = chunk.rfind('\n');
            if (end == std::string::npos) return;
            size_t start = 0;
            while (start <= end) {
                size_t nl = chunk.find('\n', start);
                std::string k = chunk.substr(start, nl - start);
                if (!k.empty() && k.back() == '\r') k.pop_back();
                if (!k.empty() && cancelled_keys.find(k) == cancelled_keys.end()) {
                    active_keys.insert(std::move(k));
                }
                start = nl + 1;
            }
            last_size += end + 1;
            last_write_time = write_time;
            return;
        }
        std::ifstream input(path);
        if (!input) return;
        std::unordered_set<std::string> refreshed;
        std::string key;
        while (std::getline(input, key)) {
            if (!key.empty() && key.back() == '\r') key.pop_back();
            if (!key.empty() && cancelled_keys.find(key) == cancelled_keys.end()) {
                refreshed.insert(std::move(key));
            }
        }
        active_keys.swap(refreshed);
        last_write_time = write_time;
        last_size = size;
        initialized = true;
    }
};

ExperimentalSkipOffloadRegistry& SkipOffloadRegistry() {
    static ExperimentalSkipOffloadRegistry registry;
    return registry;
}

bool IsExperimentalSkipOffloadKey(const std::string& key) {
    auto& registry = SkipOffloadRegistry();
    std::lock_guard<std::mutex> lock(registry.mutex);
    registry.Refresh();
    return registry.active_keys.find(key) != registry.active_keys.end();
}
}  // namespace

bool IsExperimentalSkipOffloadMarked(const std::string& key) {
    return IsExperimentalSkipOffloadKey(key);
}

bool CancelExperimentalSkipOffloadOnRead(const std::string& key) {
    auto& registry = SkipOffloadRegistry();
    std::lock_guard<std::mutex> lock(registry.mutex);
    registry.Refresh();
    const auto erased = registry.active_keys.erase(key);
    if (erased != 0) {
        registry.cancelled_keys.insert(key);
        LOG(INFO) << "[EXPERIMENTAL-CANCEL-OFFLOAD-ON-READ] key=" << key;
    }
    return erased != 0;
}

tl::expected<Effect, ErrorCode> OffloadingReclaimer::Apply(
    metadata::Namespace& ns, const route::WriteGuard& hold, const Plan& plan,
    const Report& so_far) {
    ObjectMetadata& metadata = hold.metadata();
    // A local-disk replica whose removal awaits durability no longer keeps
    // the data, so it does not spare the object its offload.
    if (metadata.HasReplica([](const Replica& replica) {
            return replica.is_local_disk_replica() && replica.is_completed();
        })) {
        return inner_.Apply(ns, hold, plan, so_far);
    }
    // The replica an offload in flight pinned keeps the data until it lands.
    if (hold.state().offloading_task.has_value()) {
        return inner_.Apply(ns, hold, plan, so_far);
    }
    // Diagnostic-only key filter for an isolated L1 admission experiment.
    // The inner reclaimer still decides which memory replicas are released;
    // record that result because a skip-branch hit alone does not prove the
    // source replica was retained or removed.
    if (IsExperimentalSkipOffloadKey(hold.key())) {
        LOG(INFO) << "[EXPERIMENTAL-SKIP-OFFLOAD-HIT] key=" << hold.key();
        const auto memory_before = metadata.CountReplicas(
            [](const Replica& replica) { return replica.is_memory_replica(); });
        const auto disk_before = metadata.CountReplicas(
            [](const Replica& replica) {
                return replica.is_local_disk_replica();
            });
        auto effect = inner_.Apply(ns, hold, plan, so_far);
        const auto memory_after = metadata.CountReplicas(
            [](const Replica& replica) { return replica.is_memory_replica(); });
        const auto disk_after = metadata.CountReplicas(
            [](const Replica& replica) {
                return replica.is_local_disk_replica();
            });
        LOG(INFO) << "[EXPERIMENTAL-SKIP-OFFLOAD-RESULT] key=" << hold.key()
                  << " planned_release_count=" << plan.release.size()
                  << " memory_replicas_before=" << memory_before
                  << " memory_replicas_after=" << memory_after
                  << " disk_replicas_before=" << disk_before
                  << " disk_replicas_after=" << disk_after
                  << " effect_released_bytes="
                  << (effect ? effect->released_bytes : 0)
                  << " needs_teardown="
                  << (effect ? effect->needs_teardown : false)
                  << " outcome="
                  << (effect ? static_cast<int>(effect->outcome) : -1)
                  << " error_code="
                  << (effect ? 0 : static_cast<int>(effect.error()));
        return effect;
    }
    if (options_.force_evict && static_cast<long>(so_far.Count(
                                    Outcome::kOffloadQueued)) >= options_.cap) {
        return WithoutOffload(ns, hold, plan, so_far, DropReason::kOffloadCap);
    }

    for (const ReplicaID id : plan.release) {
        Replica* source = metadata.GetReplicaByID(id);
        std::vector<UUID> mirror_clients;
        if (source == nullptr ||
            !queue_.Push(ns.id(), hold.key(), *source, &mirror_clients)) {
            continue;
        }
        source->inc_refcnt();
        hold.state().offloading_task =
            OffloadingTask{id, Clock::now(), std::move(mirror_clients)};

        Plan rest;
        for (const ReplicaID other : plan.release) {
            if (other != id) {
                rest.release.push_back(other);
            }
        }
        auto effect = rest.release.empty()
                          ? tl::expected<Effect, ErrorCode>(Effect{})
                          : inner_.Apply(ns, hold, rest, so_far);
        if (effect) {
            effect->outcome = Outcome::kOffloadQueued;
            effect->offload_bytes = metadata.TotalLength();
        }
        return effect;
    }

    if (options_.force_evict) {
        return WithoutOffload(ns, hold, plan, so_far,
                              DropReason::kOffloadRejected);
    }
    return Effect{};
}

tl::expected<Effect, ErrorCode> OffloadingReclaimer::WithoutOffload(
    metadata::Namespace& ns, const route::WriteGuard& hold, const Plan& plan,
    const Report& so_far, DropReason reason) {
    auto effect = inner_.Apply(ns, hold, plan, so_far);
    if (effect) {
        effect->reason = reason;
    }
    return effect;
}

}  // namespace eviction
}  // namespace mooncake
