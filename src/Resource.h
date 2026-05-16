#pragma once

#include <string>

enum class ResourceType {
    Controller,
    Login,
    Worker,
    Storage,
    Accounting,
    ConfigMap
};

enum class ResourceState {
    Pending,
    Running,
    Unhealthy,
    Deleting
};

struct Resource {
    std::string id;
    std::string cluster_name;
    ResourceType type;
    std::string group;
    ResourceState state;
    int gpus;
};
