#pragma once

#include <queue>
#include <string>
#include <unordered_set>
#include <condition_variable>
#include <mutex>
#include <optional>

enum class ReconcileQueuePushResult {
    Queued,
    Deduplicated,
    Rejected
};

class ReconcileQueue {
    public:
        explicit ReconcileQueue(size_t max_size);

        ReconcileQueuePushResult push(const std::string& cluster_name);
        std::optional<std::string> pop();
        size_t depth() const;
        void shutdown();

    private:
        std::queue<std::string> queue_;
        std::unordered_set<std::string> queued_;
        size_t max_size_;

        mutable std::mutex mutex_;
        std::condition_variable cv_;
        bool stopped_{false};
};
