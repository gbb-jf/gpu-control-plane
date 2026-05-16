#include "ReconcilerWorker.h"


ReconcilerWorker::ReconcilerWorker(ReconcileQueue &queue, ClusterStore &cluster_store, Metrics& metrics)
    : queue_(queue), cluster_store_(cluster_store), metrics_(metrics) {
}

void ReconcilerWorker::run() {
    while (running_) {
        auto cluster_name = queue_.pop();
        if (!cluster_name.has_value()) { break; }

        metrics_.recordReconcileJob();
        try {
            reconcile(cluster_name.value());
        } catch (...) {
            metrics_.recordReconcileError();
        }
    }
}

void ReconcilerWorker::start() {
    running_ = true;
    worker_thread_ = std::thread(&ReconcilerWorker::run, this);
}

void ReconcilerWorker::stop() {
    running_ = false;

    queue_.shutdown();
    if (worker_thread_.joinable()) {
        worker_thread_.join();
    }
}

void ReconcilerWorker::reconcile(const std::string& cluster_name) {
    auto spec = cluster_store_.getCluster(cluster_name);
    if (!spec.has_value()) {
        metrics_.recordReconcileError();
        return;
    }

    std::vector<Resource> desired = buildDesiredResources(spec.value());
    cluster_store_.replaceResources(cluster_name, desired);
}

std::vector<Resource> ReconcilerWorker::buildDesiredResources(const ClusterSpec &spec) {
    std::vector<Resource> resources;

    for (int i = 0; i < spec.num_controller_replicas; i++) {
        resources.push_back(
            Resource{
                .id = spec.name + "-controller" + std::to_string(i),
                .cluster_name = spec.name,
                .type = ResourceType::Controller,
                .group = "Controller",
                .state = ResourceState::Running,
                .gpus = 0
            }
        );
    }

    for (int i = 0; i < spec.num_login_replicas; ++i) {
        resources.push_back(Resource{
            .id = spec.name + "-login-" + std::to_string(i),
            .cluster_name = spec.name,
            .type = ResourceType::Login,
            .group = "login",
            .state = ResourceState::Running,
            .gpus = 0
        });
    }

    for (const auto&[name, replicas, gpus_per_worker] : spec.worker_groups) {
        for (int i = 0; i < replicas; ++i) {
            resources.push_back(Resource{
                .id = spec.name + "-" + name + "-" + std::to_string(i),
                .cluster_name = spec.name,
                .type = ResourceType::Worker,
                .group = name,
                .state = ResourceState::Running,
                .gpus = gpus_per_worker
            });
        }
    }

    if (spec.has_shared_storage) {
        resources.push_back(Resource{
            .id = spec.name + "-storage",
            .cluster_name = spec.name,
            .type = ResourceType::Storage,
            .group = "storage",
            .state = ResourceState::Running,
            .gpus = 0
        });
    }

    if (spec.accounting_enabled) {
        resources.push_back(Resource{
            .id = spec.name + "-accounting",
            .cluster_name = spec.name,
            .type = ResourceType::Accounting,
            .group = "accounting",
            .state = ResourceState::Running,
            .gpus = 0
        });
    }

    resources.push_back(Resource{
        .id = spec.name + "-config",
        .cluster_name = spec.name,
        .type = ResourceType::ConfigMap,
        .group = "config",
        .state = ResourceState::Running,
        .gpus = 0
    });

    return resources;
}
