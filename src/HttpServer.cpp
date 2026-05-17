#include "HttpServer.h"

#include <iostream>
#include <optional>
#include <nlohmann/json.hpp>

#include "ClusterStatus.h"

using json = nlohmann::json;

namespace {
    void set_json_response(httplib::Response &res, int status, const json &body) {
        res.status = status;
        res.set_content(body.dump(2), "application/json");
    }

    json metrics_snapshot_to_json(const MetricsSnapshot &snapshot) {
        return {
            {"requests_total", snapshot.requests_total},
            {"requests_failed", snapshot.requests_failed},
            {"queue_deduplicated_total", snapshot.queue_deduplicated_total},
            {"queue_rejected_total", snapshot.queue_rejected_total},
            {"reconcile_jobs_total", snapshot.reconcile_jobs_total},
            {"reconcile_errors_total", snapshot.reconcile_errors_total},
            {"repairs_total", snapshot.repairs_total},
            {"clusters_total", snapshot.clusters_total},
            {"resources_total", snapshot.resources_total},
            {"queue_depth", snapshot.queue_depth},
            {"workers_running", snapshot.workers_running},
            {"gpus_total", snapshot.gpus_total},
            {"reconcile_duration_avg_ms", snapshot.reconcile_duration_avg_ms},
            {"reconcile_duration_max_ms", snapshot.reconcile_duration_max_ms},
        };
    }

    WorkerGroupSpec parse_worker_group(const json &item) {
        WorkerGroupSpec group;
        group.name = item.at("name").get<std::string>();
        group.replicas = item.at("replicas").get<int>();
        group.gpus_per_worker = item.at("gpus_per_worker").get<int>();

        return group;
    }

    ClusterSpec parse_cluster_spec(
        const std::string &cluster_name,
        const json &body
    ) {
        ClusterSpec spec;
        spec.name = cluster_name;
        spec.num_controller_replicas = body.at("num_controller_replicas").get<int>();
        spec.num_login_replicas = body.at("num_login_replicas").get<int>();
        spec.has_shared_storage = body.at("has_shared_storage").get<bool>();
        spec.accounting_enabled = body.at("accounting_enabled").get<bool>();

        for (const auto &item: body.at("worker_groups")) {
            spec.worker_groups.push_back(parse_worker_group(item));
        }

        return spec;
    }

    bool is_valid_cluster_spec(const ClusterSpec &spec, std::string &error) {
        if (spec.name.empty()) {
            error = "cluster spec name is invalid";
            return false;
        }

        if (spec.num_controller_replicas < 0) {
            error = "controller_replicas must be >= 0";
            return false;
        }

        if (spec.num_login_replicas < 0) {
            error = "login_replicas must be >= 0";
            return false;
        }

        if (spec.worker_groups.empty()) {
            error = "worker_groups must not be empty";
            return false;
        }

        int total_workers = 0;

        for (const auto &group: spec.worker_groups) {
            if (group.name.empty()) {
                error = "worker group name must not be empty";
                return false;
            }

            if (group.replicas < 0) {
                error = "worker group replicas must be >= 0";
                return false;
            }

            if (group.gpus_per_worker <= 0) {
                error = "gpus_per_worker must be > 0";
                return false;
            }

            total_workers += group.replicas;
        }

        if (total_workers > 256) {
            error = "worker replica limit exceeded";
            return false;
        }

        return true;
    }

    std::optional<std::string> resource_to_fail(
        const ClusterStore &store,
        const std::string &cluster_name,
        const json &body
    ) {
        if (body.contains("resource_id")) {
            return body.at("resource_id").get<std::string>();
        }

        for (const auto &resource: store.getResources(cluster_name)) {
            if (resource.state == ResourceState::Running) {
                return resource.id;
            }
        }

        return std::nullopt;
    }
}

HttpServer::HttpServer(ClusterStore &store, ReconcileQueue &queue, Metrics &metrics)
    : store_(store), queue_(queue), metrics_(metrics) {
    register_routes();
}

void HttpServer::listen(const std::string &address, int port) {
    server_.Get("/healthz", [](const httplib::Request &req, httplib::Response &res) {
        res.set_content("ok\n", "text/plain");
    });

    std::cout << "Listening on " << address << ":" << port << "\n";

    server_.listen(address, port);
}

void HttpServer::stop() {
    server_.stop();
}

void HttpServer::register_routes() {
    server_.Put(R"(/clusters/([A-Za-z0-9_-]+))",
                [this](const httplib::Request &req, httplib::Response &res) {
                    metrics_.recordRequest();
                    const std::string cluster_name = req.matches[1];

                    try {
                        const auto body = json::parse(req.body);
                        ClusterSpec spec = parse_cluster_spec(cluster_name, body);

                        if (std::string validation_error; !is_valid_cluster_spec(spec, validation_error)) {
                            metrics_.recordRequestFailed();
                            set_json_response(
                                res,
                                400,
                                {
                                    {"error", validation_error},
                                }
                            );
                            return;
                        }

                        store_.upsertCluster(spec);
                        const ReconcileQueuePushResult queue_result = queue_.push(cluster_name);
                        if (queue_result == ReconcileQueuePushResult::Rejected) {
                            metrics_.recordQueueRejected();
                            metrics_.recordRequestFailed();
                            set_json_response(
                                res,
                                429,
                                {
                                    {"error", "reconcile queue full"}
                                }
                            );
                            return;
                        }
                        if (queue_result == ReconcileQueuePushResult::Deduplicated) {
                            metrics_.recordQueueDeduplicated();
                        }

                        set_json_response(
                            res,
                            202,
                            {
                                {"message", "cluster spec accepted"},
                                {"cluster", cluster_name}
                            }
                        );
                    } catch (const json::parse_error &e) {
                        metrics_.recordRequestFailed();
                        set_json_response(
                            res,
                            400,
                            {
                                {"error", e.what()},
                                {"details", e.what()}
                            }
                        );
                    } catch (const json::type_error &ex) {
                        metrics_.recordRequestFailed();
                        set_json_response(
                            res,
                            400,
                            {
                                {"error", "invalid field type"},
                                {"details", ex.what()}
                            }
                        );
                    } catch (const std::exception &ex) {
                        metrics_.recordRequestFailed();
                        set_json_response(
                            res,
                            500,
                            {
                                {"error", "internal server error"},
                                {"details", ex.what()}
                            }
                        );
                    }
                }
    );

    server_.Get(R"(/clusters/([A-Za-z0-9_-]+))",
                [this](const httplib::Request &req, httplib::Response &res) {
                    metrics_.recordRequest();
                    const std::string cluster_name = req.matches[1];

                    auto spec = store_.getCluster(cluster_name);
                    if (!spec.has_value()) {
                        metrics_.recordRequestFailed();
                        set_json_response(
                            res,
                            404,
                            {
                                {"error", "cluster not found"},
                                {"cluster", cluster_name}
                            }
                        );
                        return;
                    }

                    const ClusterStatus status = store_.getStatus(cluster_name);
                    set_json_response(
                        res,
                        200,
                        {
                            {"name", status.name},
                            {"desired_controllers", status.desired_controllers},
                            {"running_controllers", status.running_controllers},
                            {"desired_login_nodes", status.desired_login_nodes},
                            {"running_login_nodes", status.running_login_nodes},
                            {"desired_workers", status.desired_workers},
                            {"running_workers", status.running_workers},
                            {"unhealthy_resources", status.unhealthy_resources},
                            {"total_resources", status.total_resources},
                            {"total_gpus", status.total_gpus},
                            {"shared_storage_ready", status.shared_storage_ready},
                            {"accounting_ready", status.accounting_ready},
                            {"ready", status.ready},
                        }
                    );
                }
    );

    server_.Post(R"(/clusters/([A-Za-z0-9_-]+)/simulate-failure)",
                 [this](const httplib::Request &req, httplib::Response &res) {
                     metrics_.recordRequest();
                     const std::string cluster_name = req.matches[1];

                     try {
                         const auto spec = store_.getCluster(cluster_name);
                         if (!spec.has_value()) {
                             metrics_.recordRequestFailed();
                             set_json_response(
                                 res,
                                 404,
                                 {
                                     {"error", "cluster not found"},
                                     {"cluster", cluster_name}
                                 }
                             );
                             return;
                         }

                         const json body = req.body.empty() ? json::object() : json::parse(req.body);
                         const auto resource_id = resource_to_fail(store_, cluster_name, body);
                         if (!resource_id.has_value() || !store_.markResourceUnhealthy(cluster_name, resource_id.value())) {
                             metrics_.recordRequestFailed();
                             set_json_response(
                                 res,
                                 404,
                                 {
                                     {"error", "resource not found"},
                                     {"cluster", cluster_name}
                                 }
                             );
                             return;
                         }

                         const ReconcileQueuePushResult queue_result = queue_.push(cluster_name);
                         if (queue_result == ReconcileQueuePushResult::Rejected) {
                             metrics_.recordQueueRejected();
                             metrics_.recordRequestFailed();
                             set_json_response(
                                 res,
                                 429,
                                 {
                                     {"error", "reconcile queue full"}
                                 }
                             );
                             return;
                         }
                         if (queue_result == ReconcileQueuePushResult::Deduplicated) {
                             metrics_.recordQueueDeduplicated();
                         }

                         set_json_response(
                             res,
                             202,
                             {
                                 {"message", "failure simulated"},
                                 {"cluster", cluster_name},
                                 {"resource_id", resource_id.value()}
                             }
                         );
                     } catch (const json::parse_error &e) {
                         metrics_.recordRequestFailed();
                         set_json_response(
                             res,
                             400,
                             {
                                 {"error", e.what()},
                                 {"details", e.what()}
                             }
                         );
                     } catch (const json::type_error &ex) {
                         metrics_.recordRequestFailed();
                         set_json_response(
                             res,
                             400,
                             {
                                 {"error", "invalid field type"},
                                 {"details", ex.what()}
                             }
                         );
                     } catch (const std::exception &ex) {
                         metrics_.recordRequestFailed();
                         set_json_response(
                             res,
                             500,
                             {
                                 {"error", "internal server error"},
                                 {"details", ex.what()}
                             }
                         );
                     }
                 }
    );

    server_.Get("/metrics",
                [this](const httplib::Request &req, httplib::Response &res) {
                    metrics_.recordRequest();
                    const ClusterMetricsTotals totals = store_.metricsTotals();

                    const MetricsSnapshot snapshot = metrics_.snapshot(
                        store_.clusterCount(),
                        store_.resourceCount(),
                        queue_.depth(),
                        totals.workers_running,
                        totals.gpus_total
                    );

                    set_json_response(res, 200, metrics_snapshot_to_json(snapshot));
                }
    );
}
