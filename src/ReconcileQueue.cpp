#include "ReconcileQueue.h"

ReconcileQueue::ReconcileQueue(const size_t max_size) : max_size_(max_size) {
}

ReconcileQueuePushResult ReconcileQueue::push(const std::string &cluster_name) {
    std::lock_guard lock(mutex_);

    if (stopped_) {
        return ReconcileQueuePushResult::Rejected;
    }

    if (queued_.contains(cluster_name)) {
        return ReconcileQueuePushResult::Deduplicated;
    }

    if (queue_.size() >= max_size_) {
        return ReconcileQueuePushResult::Rejected;
    }

    queue_.push(cluster_name);
    queued_.insert(cluster_name);
    cv_.notify_one();

    return ReconcileQueuePushResult::Queued;
}

std::optional<std::string> ReconcileQueue::pop() {
    std::unique_lock lock(mutex_);

    cv_.wait(lock, [&] {
        return stopped_ || !queue_.empty();
    });

    if (queued_.empty()) {
        return std::nullopt;
    }

    std::string cluster_name = queue_.front();
    queue_.pop();
    queued_.erase(cluster_name);

    return cluster_name;
}

size_t ReconcileQueue::depth() const {
    std::lock_guard lock(mutex_);
    return queue_.size();
}

void ReconcileQueue::shutdown() {
    std::lock_guard lock(mutex_);

    stopped_ = true;

    cv_.notify_all();
}
