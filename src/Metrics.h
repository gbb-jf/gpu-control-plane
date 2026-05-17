#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>

struct MetricsSnapshot {
    std::uint64_t requests_total = 0;
    std::uint64_t requests_failed = 0;
    std::uint64_t queue_deduplicated_total = 0;
    std::uint64_t queue_rejected_total = 0;
    std::uint64_t reconcile_jobs_total = 0;
    std::uint64_t reconcile_errors_total = 0;
    std::uint64_t repairs_total = 0;
    std::size_t clusters_total = 0;
    std::size_t resources_total = 0;
    std::size_t queue_depth = 0;
    std::size_t workers_running = 0;
    std::size_t gpus_total = 0;
    std::uint64_t reconcile_duration_avg_ms = 0;
    std::uint64_t reconcile_duration_max_ms = 0;
};

class Metrics {
public:
    void recordRequest();

    void recordRequestFailed();

    void recordQueueDeduplicated();

    void recordQueueRejected();

    void recordReconcileJob();

    void recordReconcileError();

    void recordRepair();

    void recordReconcileDuration(std::chrono::milliseconds duration);

    MetricsSnapshot snapshot(
        std::size_t clusters_total,
        std::size_t resources_total,
        std::size_t queue_depth,
        std::size_t workers_running,
        std::size_t gpus_total
    ) const;

private:
    std::atomic<std::uint64_t> requests_total_{0};
    std::atomic<std::uint64_t> requests_failed_{0};
    std::atomic<std::uint64_t> queue_deduplicated_total_{0};
    std::atomic<std::uint64_t> queue_rejected_total_{0};
    std::atomic<std::uint64_t> reconcile_jobs_total_{0};
    std::atomic<std::uint64_t> reconcile_errors_total_{0};
    std::atomic<std::uint64_t> repairs_total_{0};
    std::atomic<std::uint64_t> reconcile_duration_total_ms_{0};
    std::atomic<std::uint64_t> reconcile_duration_samples_{0};
    std::atomic<std::uint64_t> reconcile_duration_max_ms_{0};
};
