#pragma once

#include <string>

#include "ClusterStore.h"
#include "Metrics.h"
#include "ReconcileQueue.h"
#include <httplib.h>

class HttpServer {
    public:
        HttpServer(ClusterStore &store, ReconcileQueue& queue, Metrics& metrics);

        void listen(const std::string &address, int port);

    private:
        ClusterStore &store_;
        ReconcileQueue& queue_;
        Metrics& metrics_;
        httplib::Server server_;
        void register_routes();
};
