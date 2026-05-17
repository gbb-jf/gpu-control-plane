#include "Metrics.h"

void Metrics::recordRequest() {
    requests_total_.fetch_add(1, std::memory_order_relaxed);
}

void Metrics::recordRequestFailed() {
    requests_failed_.fetch_add(1, std::memory_order_relaxed);
}

void Metrics::recordQueueDeduplicated() {
    queue_deduplicated_total_.fetch_add(1, std::memory_order_relaxed);
}

void Metrics::recordQueueRejected() {
    queue_rejected_total_.fetch_add(1, std::memory_order_relaxed);
}

void Metrics::recordReconcileJob() {
    reconcile_jobs_total_.fetch_add(1, std::memory_order_relaxed);
}

void Metrics::recordReconcileError() {
    reconcile_errors_total_.fetch_add(1, std::memory_order_relaxed);
}

void Metrics::recordRepair() {
    repairs_total_.fetch_add(1, std::memory_order_relaxed);
}

void Metrics::recordReconcileDuration(const std::chrono::milliseconds duration) {
    const auto duration_ms = static_cast<std::uint64_t>(duration.count());
    reconcile_duration_total_ms_.fetch_add(duration_ms, std::memory_order_relaxed);
    reconcile_duration_samples_.fetch_add(1, std::memory_order_relaxed);

    auto current_max = reconcile_duration_max_ms_.load(std::memory_order_relaxed);
    while (duration_ms > current_max &&
           !reconcile_duration_max_ms_.compare_exchange_weak(
               current_max,
               duration_ms,
               std::memory_order_relaxed,
               std::memory_order_relaxed
           )) {
    }
}

MetricsSnapshot Metrics::snapshot(
    const std::size_t clusters_total,
    const std::size_t resources_total,
    const std::size_t queue_depth,
    const std::size_t workers_running,
    const std::size_t gpus_total
) const {
    const auto duration_samples = reconcile_duration_samples_.load(std::memory_order_relaxed);
    const auto duration_total = reconcile_duration_total_ms_.load(std::memory_order_relaxed);

    return MetricsSnapshot{
        .requests_total = requests_total_.load(std::memory_order_relaxed),
        .requests_failed = requests_failed_.load(std::memory_order_relaxed),
        .queue_deduplicated_total = queue_deduplicated_total_.load(std::memory_order_relaxed),
        .queue_rejected_total = queue_rejected_total_.load(std::memory_order_relaxed),
        .reconcile_jobs_total = reconcile_jobs_total_.load(std::memory_order_relaxed),
        .reconcile_errors_total = reconcile_errors_total_.load(std::memory_order_relaxed),
        .repairs_total = repairs_total_.load(std::memory_order_relaxed),
        .clusters_total = clusters_total,
        .resources_total = resources_total,
        .queue_depth = queue_depth,
        .workers_running = workers_running,
        .gpus_total = gpus_total,
        .reconcile_duration_avg_ms = duration_samples == 0 ? 0 : duration_total / duration_samples,
        .reconcile_duration_max_ms = reconcile_duration_max_ms_.load(std::memory_order_relaxed),
    };
}
