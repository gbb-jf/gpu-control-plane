
#include <iostream>
#include <ostream>

#include "ClusterStore.h"
#include "HttpServer.h"
#include "ReconcilerWorker.h"
#include "ReconcileQueue.h"

int main() {
    ClusterStore store;
    ReconcileQueue queue(1000);

    ReconcilerWorker reconciler(queue, store);

    std::cout << "Starting reconciler worker..." << std::endl;
    reconciler.start();

    HttpServer server(store, queue);

    server.listen("0.0.0.0", 8080);

    std::cout << "HTTP server stopped. Shutting down..." << std::endl;

    queue.shutdown();
    reconciler.stop();

    return 0;
}
