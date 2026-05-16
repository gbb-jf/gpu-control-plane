#pragma once

#include "ClusterSpec.h"
#include "Resource.h"

#include <string>
#include <vector>
#include <optional>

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

        bool markResourceUnhealthy(const std::string &cluster_name, const std::string &resource_id);


    private:
        std::mutex mutex_;
        std::unordered_map<std::string, ClusterSpec> specs_;
        std::unordered_map<std::string, std::vector<Resource>> resources_;
};
