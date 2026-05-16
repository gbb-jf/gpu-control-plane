#pragma once

#include <string>

#include "ClusterStore.h"
#include "ReconcileQueue.h"
#include <httplib.h>

class HttpServer {
    public:
        HttpServer(ClusterStore &store, ReconcileQueue& queue);

        void listen(const std::string &address, int port);

    private:
        ClusterStore &store_;
        ReconcileQueue& queue_;
        httplib::Server server_;
        void register_routes();
};
