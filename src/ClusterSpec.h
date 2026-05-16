#pragma once

#include <iostream>
#include "string"

using namespace std;

struct WorkerGroupSpec {
    // a set of similar workers
    std::string name;
    int replicas;
    int gpus_per_worker;
};


struct ClusterSpec {
    std::string name;
    int num_controller_replicas; // how many slurm controller resources
    int num_login_replicas; // how many login nodes
    std::vector<WorkerGroupSpec> worker_groups;
    bool has_shared_storage; // has shared storage
    bool accounting_enabled; // has accounting service
};
