#include "ClusterStore.h"

#include <ranges>

ClusterStore::ClusterStore() = default;

void ClusterStore::upsertCluster(const ClusterSpec &spec) {
    std::lock_guard lock(mutex_);
    specs_[spec.name] = spec;
}

std::optional<ClusterSpec> ClusterStore::getCluster(const std::string &cluster_name) const {
    std::lock_guard lock(mutex_);

    const auto it = specs_.find(cluster_name);
    if (it == specs_.end()) {
        return std::nullopt;
    }

    return it->second;
}

std::vector<ClusterSpec> ClusterStore::listClusterSpecs() const {
    std::lock_guard lock(mutex_);

    std::vector<ClusterSpec> clusters;
    clusters.reserve(specs_.size());

    for (const auto &specs: specs_ | views::values) {
        clusters.push_back(specs);
    }

    return clusters;
}

void ClusterStore::replaceResources(
    const std::string &cluster_name,
    const std::vector<Resource> &resources
) {
    std::lock_guard lock(mutex_);
    resources_.insert_or_assign(cluster_name, resources);
}

std::vector<Resource> ClusterStore::getResources(const std::string &cluster_name) const {
    std::lock_guard lock(mutex_);

    const auto it = resources_.find(cluster_name);
    if (it == resources_.end()) {
        return {};
    }

    return it->second;
}

ClusterStatus ClusterStore::getStatus(const std::string &cluster_name) const {
    std::lock_guard lock(mutex_);

    ClusterStatus status;
    status.name = cluster_name;

    const auto spec_it = specs_.find(cluster_name);
    if (spec_it == specs_.end()) {
        return status;
    }

    const ClusterSpec &spec = spec_it->second;

    status.desired_controllers = spec.num_controller_replicas;
    status.desired_login_nodes = spec.num_login_replicas;

    for (const auto &group: spec.worker_groups) {
        status.desired_workers += group.replicas;
        status.total_gpus += group.replicas * group.gpus_per_worker;
    }

    const auto resources_it = resources_.find(cluster_name);
    if (resources_it == resources_.end()) {
        return status;
    }

    for (const auto &resource: resources_it->second) {
        status.total_resources++;

        if (resource.state == ResourceState::Unhealthy) {
            status.unhealthy_resources++;
            continue;
        }

        if (resource.state != ResourceState::Running) {
            continue;
        }

        switch (resource.type) {
            case ResourceType::Controller:
                status.running_controllers++;
                break;
            case ResourceType::Login:
                status.running_login_nodes++;
                break;
            case ResourceType::Worker:
                status.running_workers++;
                break;
            case ResourceType::Storage:
                status.shared_storage_ready = true;
                break;
            case ResourceType::Accounting:
                status.accounting_ready = true;
                break;
            case ResourceType::ConfigMap:
                break;
        }
    }

    status.ready =
            status.running_controllers == status.desired_controllers &&
            status.running_login_nodes == status.desired_login_nodes &&
            status.running_workers == status.desired_workers &&
            status.unhealthy_resources == 0 &&
            (!spec.has_shared_storage || status.shared_storage_ready) &&
            (!spec.accounting_enabled || status.accounting_ready);

    return status;
}

std::size_t ClusterStore::clusterCount() const {
    std::lock_guard lock(mutex_);
    return specs_.size();
}

std::size_t ClusterStore::resourceCount() const {
    std::lock_guard lock(mutex_);

    std::size_t count = 0;
    for (const auto &resources: resources_ | std::views::values) {
        count += resources.size();
    }

    return count;
}

ClusterMetricsTotals ClusterStore::metricsTotals() const {
    std::lock_guard lock(mutex_);

    ClusterMetricsTotals totals;
    for (const auto &resources: resources_ | std::views::values) {
        for (const auto &resource: resources) {
            if (resource.type == ResourceType::Worker && resource.state == ResourceState::Running) {
                totals.workers_running++;
                totals.gpus_total += resource.gpus;
            }
        }
    }

    return totals;
}

bool ClusterStore::markResourceUnhealthy(const std::string &cluster_name, const std::string &resource_id) {
    std::lock_guard lock(mutex_);

    const auto it = resources_.find(cluster_name);
    if (it == resources_.end()) {
        return false;
    }

    for (auto &resource: it->second) {
        if (resource.id == resource_id) {
            resource.state = ResourceState::Unhealthy;
            return true;
        }
    }

    return false;
}
