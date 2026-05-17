#include <gtest/gtest.h>

#include <chrono>
#include <string>
#include <thread>

#include <httplib.h>
#include <nlohmann/json.hpp>

#include "ClusterStore.h"
#include "HttpServer.h"
#include "Metrics.h"
#include "ReconcileQueue.h"
#include "ReconcilerWorker.h"

using json = nlohmann::json;
using namespace std::chrono_literals;

namespace {
ClusterSpec make_training_spec() {
    return ClusterSpec{
        .name = "training-a",
        .num_controller_replicas = 1,
        .num_login_replicas = 1,
        .worker_groups = {
            WorkerGroupSpec{
                .name = "gpu-h100",
                .replicas = 4,
                .gpus_per_worker = 8,
            },
        },
        .has_shared_storage = true,
        .accounting_enabled = true,
    };
}

bool wait_until(const std::function<bool()>& condition) {
    constexpr int max_attempts = 50;
    for (int i = 0; i < max_attempts; ++i) {
        if (condition()) {
            return true;
        }
        std::this_thread::sleep_for(20ms);
    }
    return false;
}
}

TEST(ClusterStoreTest, StoresResourcesAndReportsReadyStatus) {
    ClusterStore store;
    const ClusterSpec spec = make_training_spec();

    store.upsertCluster(spec);
    store.replaceResources(
        spec.name,
        {
            {.id = "training-a-controller-0", .cluster_name = spec.name, .type = ResourceType::Controller, .group = "controller", .state = ResourceState::Running, .gpus = 0},
            {.id = "training-a-login-0", .cluster_name = spec.name, .type = ResourceType::Login, .group = "login", .state = ResourceState::Running, .gpus = 0},
            {.id = "training-a-gpu-h100-0", .cluster_name = spec.name, .type = ResourceType::Worker, .group = "gpu-h100", .state = ResourceState::Running, .gpus = 8},
            {.id = "training-a-gpu-h100-1", .cluster_name = spec.name, .type = ResourceType::Worker, .group = "gpu-h100", .state = ResourceState::Running, .gpus = 8},
            {.id = "training-a-gpu-h100-2", .cluster_name = spec.name, .type = ResourceType::Worker, .group = "gpu-h100", .state = ResourceState::Running, .gpus = 8},
            {.id = "training-a-gpu-h100-3", .cluster_name = spec.name, .type = ResourceType::Worker, .group = "gpu-h100", .state = ResourceState::Running, .gpus = 8},
            {.id = "training-a-storage", .cluster_name = spec.name, .type = ResourceType::Storage, .group = "storage", .state = ResourceState::Running, .gpus = 0},
            {.id = "training-a-accounting", .cluster_name = spec.name, .type = ResourceType::Accounting, .group = "accounting", .state = ResourceState::Running, .gpus = 0},
            {.id = "training-a-config", .cluster_name = spec.name, .type = ResourceType::ConfigMap, .group = "config", .state = ResourceState::Running, .gpus = 0},
        }
    );

    const auto stored = store.getCluster("training-a");
    ASSERT_TRUE(stored.has_value());
    EXPECT_EQ(stored->name, "training-a");
    EXPECT_EQ(store.clusterCount(), 1);
    EXPECT_EQ(store.resourceCount(), 9);

    const ClusterStatus status = store.getStatus("training-a");
    EXPECT_EQ(status.desired_controllers, 1);
    EXPECT_EQ(status.running_controllers, 1);
    EXPECT_EQ(status.desired_login_nodes, 1);
    EXPECT_EQ(status.running_login_nodes, 1);
    EXPECT_EQ(status.desired_workers, 4);
    EXPECT_EQ(status.running_workers, 4);
    EXPECT_EQ(status.total_resources, 9);
    EXPECT_EQ(status.total_gpus, 32);
    EXPECT_TRUE(status.shared_storage_ready);
    EXPECT_TRUE(status.accounting_ready);
    EXPECT_TRUE(status.ready);
}

TEST(ReconcileQueueTest, DeduplicatesAndRejectsWhenFullOrStopped) {
    ReconcileQueue queue(1);

    EXPECT_EQ(queue.push("training-a"), ReconcileQueuePushResult::Queued);
    EXPECT_EQ(queue.push("training-a"), ReconcileQueuePushResult::Deduplicated);
    EXPECT_EQ(queue.depth(), 1);
    EXPECT_EQ(queue.push("training-b"), ReconcileQueuePushResult::Rejected);

    const auto popped = queue.pop();
    ASSERT_TRUE(popped.has_value());
    EXPECT_EQ(*popped, "training-a");
    EXPECT_EQ(queue.depth(), 0);

    queue.shutdown();
    EXPECT_EQ(queue.push("training-c"), ReconcileQueuePushResult::Rejected);
}

TEST(MetricsTest, RecordsCountersAndSnapshotsDynamicValues) {
    Metrics metrics;

    metrics.recordRequest();
    metrics.recordRequest();
    metrics.recordRequestFailed();
    metrics.recordQueueDeduplicated();
    metrics.recordQueueRejected();
    metrics.recordReconcileJob();
    metrics.recordReconcileError();

    const MetricsSnapshot snapshot = metrics.snapshot(3, 9, 1);
    EXPECT_EQ(snapshot.requests_total, 2);
    EXPECT_EQ(snapshot.requests_failed, 1);
    EXPECT_EQ(snapshot.queue_deduplicated_total, 1);
    EXPECT_EQ(snapshot.queue_rejected_total, 1);
    EXPECT_EQ(snapshot.reconcile_jobs_total, 1);
    EXPECT_EQ(snapshot.reconcile_errors_total, 1);
    EXPECT_EQ(snapshot.clusters_total, 3);
    EXPECT_EQ(snapshot.resources_total, 9);
    EXPECT_EQ(snapshot.queue_depth, 1);
}

TEST(ReconcilerWorkerTest, CreatesSimulatedResourcesAndMetrics) {
    ClusterStore store;
    Metrics metrics;
    ReconcileQueue queue(10);

    store.upsertCluster(make_training_spec());
    ASSERT_EQ(queue.push("training-a"), ReconcileQueuePushResult::Queued);

    ReconcilerWorker worker(queue, store, metrics);
    worker.start();

    ASSERT_TRUE(wait_until([&] {
        return store.resourceCount() == 9;
    }));
    worker.stop();

    const ClusterStatus status = store.getStatus("training-a");
    EXPECT_TRUE(status.ready);
    EXPECT_EQ(status.total_resources, 9);
    EXPECT_EQ(status.total_gpus, 32);

    const MetricsSnapshot snapshot = metrics.snapshot(store.clusterCount(), store.resourceCount(), queue.depth());
    EXPECT_EQ(snapshot.reconcile_jobs_total, 1);
    EXPECT_EQ(snapshot.reconcile_errors_total, 0);
}

TEST(HttpServerTest, ServesDay1PutStatusAndMetrics) {
    ClusterStore store;
    Metrics metrics;
    ReconcileQueue queue(10);
    ReconcilerWorker worker(queue, store, metrics);
    HttpServer server(store, queue, metrics);

    worker.start();
    std::thread server_thread([&] {
        server.listen("127.0.0.1", 18080);
    });

    httplib::Client client("127.0.0.1", 18080);
    ASSERT_TRUE(wait_until([&] {
        const auto res = client.Get("/healthz");
        return res && res->status == 200;
    }));

    const json request = {
        {"num_controller_replicas", 1},
        {"num_login_replicas", 1},
        {"worker_groups", json::array({
            {
                {"name", "gpu-h100"},
                {"replicas", 4},
                {"gpus_per_worker", 8},
            },
        })},
        {"has_shared_storage", true},
        {"accounting_enabled", true},
    };

    const auto put_res = client.Put("/clusters/training-a", request.dump(), "application/json");
    ASSERT_TRUE(put_res);
    EXPECT_EQ(put_res->status, 202);

    ASSERT_TRUE(wait_until([&] {
        return store.resourceCount() == 9;
    }));

    const auto status_res = client.Get("/clusters/training-a");
    ASSERT_TRUE(status_res);
    ASSERT_EQ(status_res->status, 200);

    const json status = json::parse(status_res->body);
    EXPECT_EQ(status.at("desired_controllers"), 1);
    EXPECT_EQ(status.at("running_controllers"), 1);
    EXPECT_EQ(status.at("desired_login_nodes"), 1);
    EXPECT_EQ(status.at("running_login_nodes"), 1);
    EXPECT_EQ(status.at("desired_workers"), 4);
    EXPECT_EQ(status.at("running_workers"), 4);
    EXPECT_EQ(status.at("total_resources"), 9);
    EXPECT_EQ(status.at("total_gpus"), 32);
    EXPECT_TRUE(status.at("shared_storage_ready"));
    EXPECT_TRUE(status.at("accounting_ready"));
    EXPECT_TRUE(status.at("ready"));

    const auto metrics_res = client.Get("/metrics");
    ASSERT_TRUE(metrics_res);
    ASSERT_EQ(metrics_res->status, 200);

    const json metrics_body = json::parse(metrics_res->body);
    EXPECT_EQ(metrics_body.at("requests_total"), 3);
    EXPECT_EQ(metrics_body.at("requests_failed"), 0);
    EXPECT_EQ(metrics_body.at("clusters_total"), 1);
    EXPECT_EQ(metrics_body.at("resources_total"), 9);
    EXPECT_EQ(metrics_body.at("queue_depth"), 0);
    EXPECT_EQ(metrics_body.at("reconcile_jobs_total"), 1);
    EXPECT_EQ(metrics_body.at("reconcile_errors_total"), 0);

    server.stop();
    worker.stop();
    if (server_thread.joinable()) {
        server_thread.join();
    }
}
