#pragma once

#include "ClusterStore.h"
#include "Metrics.h"
#include "ReconcileQueue.h"
#include <thread>

#include "ReconcilerWorker.h"

class ReconcilerPool {
    public:
        ReconcilerPool(ReconcileQueue &queue, ClusterStore &cluster_store, Metrics &metrics, int worker_count);

        void start();

        void stop();

    private:
        void workerLoop();
        bool startReconciling(const std::string& cluster_name);
        void stopReconciling(const std::string& cluster_name);

        std::thread worker_thread_;
        ClusterStore& store_;
        ReconcileQueue& queue_;
        Metrics& metrics_;
        int worker_count_;

        std::atomic<bool> running_{false};
        std::vector<std::unique_ptr<std::thread>> workers_;

        std::mutex reconciling_mutex_;
        std::unordered_set<std::string> reconciling_;
};
