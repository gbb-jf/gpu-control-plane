#pragma once

#include "ClusterSpec.h"
#include "Resource.h"

#include <cstddef>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "ClusterStatus.h"


class ClusterStore {
    public:
        ClusterStore();
        void upsertCluster(const ClusterSpec &spec);
        std::optional<ClusterSpec> getCluster(const std::string &cluster_name);
        std::vector<ClusterSpec> listClusterSpecs();

        void replaceResources(
            const std::string& cluster_name,
            const std::vector<Resource>& resources
        );

        std::vector<Resource> getResources(const std::string &cluster_name);

        ClusterStatus getStatus(const std::string& cluster_name);

        std::size_t clusterCount() const;
        std::size_t resourceCount() const;

        bool markResourceUnhealthy(const std::string &cluster_name, const std::string &resource_id);


    private:
        mutable std::mutex mutex_;
        std::unordered_map<std::string, ClusterSpec> specs_;
        std::unordered_map<std::string, std::vector<Resource>> resources_;
};
