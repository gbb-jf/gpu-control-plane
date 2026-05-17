
#include <iostream>
#include <ostream>

#include "ClusterStore.h"
#include "HttpServer.h"
#include "Metrics.h"
#include "ReconcilerWorker.h"
#include "ReconcileQueue.h"
#include "ReconcilerPool.h"

int main() {
    ClusterStore store;
    Metrics metrics;
    ReconcileQueue queue(1000);

    ReconcilerPool reconciler(queue, store, metrics, 4);

    std::cout << "Starting reconciler pool..." << std::endl;
    reconciler.start();

    HttpServer server(store, queue, metrics);

    server.listen("0.0.0.0", 8080);

    std::cout << "HTTP server stopped. Shutting down..." << std::endl;

    queue.shutdown();
    reconciler.stop();

    return 0;
}
