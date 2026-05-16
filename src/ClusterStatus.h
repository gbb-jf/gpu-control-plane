#pragma once
#include <string>


struct ClusterStatus {
    std::string name;

    int desired_controllers = 0;
    int running_controllers = 0;

    int desired_login_nodes = 0;
    int running_login_nodes = 0;

    int desired_workers = 0;
    int running_workers = 0;

    int unhealthy_resources = 0;
    int total_gpus = 0;
    int total_resources = 0;

    bool shared_storage_ready = false;
    bool accounting_ready = false;

    bool ready = false;
};
