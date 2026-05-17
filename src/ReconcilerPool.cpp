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

        ReconcilerWorker worker(store_, metrics_);
        worker.run(cluster_name.value());
    }
}
