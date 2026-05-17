#pragma once
#include "ClusterStore.h"
#include "Metrics.h"
#include "ReconcileQueue.h"
#include <atomic>
#include <thread>


class ReconcilerWorker {
public:
    ReconcilerWorker(ReconcileQueue &queue, ClusterStore &cluster_store, Metrics &metrics);

    void start();

    void stop();

private:
    void run();

    ReconcileQueue &queue_;
    ClusterStore &cluster_store_;
    Metrics &metrics_;
    std::atomic<bool> running_{false};
    std::thread worker_thread_;

    void reconcile(const std::string &cluster_name) const;

    static std::vector<Resource> reconcileResources(
        std::vector<Resource>& desired,
        std::vector<Resource>& current
    );

    static std::vector<Resource> buildDesiredResources(
        const ClusterSpec &spec
    );
};
