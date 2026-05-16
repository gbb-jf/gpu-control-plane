#pragma once

#include <atomic>
#include <cstddef>

struct MetricsSnapshot {
    std::uint64_t requests_total = 0;
    std::uint64_t requests_failed = 0;
    std::uint64_t queue_deduplicated_total = 0;
    std::uint64_t queue_rejected_total = 0;
    std::uint64_t reconcile_jobs_total = 0;
    std::uint64_t reconcile_errors_total = 0;
    std::size_t clusters_total = 0;
    std::size_t resources_total = 0;
    std::size_t queue_depth = 0;
};

class Metrics {
public:
    void recordRequest();

    void recordRequestFailed();

    void recordQueueDeduplicated();

    void recordQueueRejected();

    void recordReconcileJob();

    void recordReconcileError();

    MetricsSnapshot snapshot(
        std::size_t clusters_total,
        std::size_t resources_total,
        std::size_t queue_depth
    ) const;

private:
    std::atomic<std::uint64_t> requests_total_{0};
    std::atomic<std::uint64_t> requests_failed_{0};
    std::atomic<std::uint64_t> queue_deduplicated_total_{0};
    std::atomic<std::uint64_t> queue_rejected_total_{0};
    std::atomic<std::uint64_t> reconcile_jobs_total_{0};
    std::atomic<std::uint64_t> reconcile_errors_total_{0};
};
