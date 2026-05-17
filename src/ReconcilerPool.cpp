#include "ReconcilerPool.h"

#include "ReconcilerWorker.h"

ReconcilerPool::ReconcilerPool(ReconcileQueue &queue, ClusterStore &cluster_store, Metrics &metrics, const int worker_count) :
store_(cluster_store),
queue_(queue),
metrics_(metrics),
worker_count_(worker_count) {}


void ReconcilerPool::start() {
    running_ = true;
    workers_.reserve(worker_count_);
    for (int i = 0; i < worker_count_; ++i) {
        workers_.push_back(std::make_unique<std::thread>(&ReconcilerPool::workerLoop, this));
    }
    worker_thread_ = std::thread(&ReconcilerPool::workerLoop, this);
}

void ReconcilerPool::stop() {
    running_ = false;
    queue_.shutdown();

    for (auto &worker : workers_) {
        if (worker->joinable()) {
            worker->join();
        }
    }
}

void ReconcilerPool::workerLoop() {
    while (running_) {
        auto cluster_name = queue_.pop();
        if (!cluster_name.has_value()) {
            continue;
        }

        if (!startReconciling(cluster_name.value())) {
            queue_.push(cluster_name.value());
        }

        ReconcilerWorker worker(store_, metrics_);
        worker.run(cluster_name.value());

        stopReconciling(cluster_name.value());
    }
}

bool ReconcilerPool::startReconciling(const std::string& cluster_name) {
    std::lock_guard lock(reconciling_mutex_);

    if (reconciling_.contains(cluster_name)) {
        return false;
    }

    reconciling_.insert(cluster_name);
    return true;
}

void ReconcilerPool::stopReconciling(const std::string& cluster_name) {
    std::lock_guard<std::mutex> lock(reconciling_mutex_);

    reconciling_.erase(cluster_name);
}
