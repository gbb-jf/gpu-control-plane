#pragma once
#include "ClusterStore.h"
#include "Metrics.h"
#include "ReconcileQueue.h"
#include <atomic>
#include <thread>


class ReconcilerWorker {
public:
    ReconcilerWorker(ClusterStore &cluster_store, Metrics &metrics);

    void run(const std::string& cluster_name);
    std::atomic<bool> running{false};

private:
    std::string cluster_name_;
    ClusterStore &cluster_store_;
    Metrics &metrics_;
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
