#include "sensor_pipeline/pipeline.hpp"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <numeric>
#include <stdexcept>
#include <thread>
#include <utility>

using namespace std;

namespace sensor_pipeline {
namespace {

double percentile(vector<double> values, double p) {
    if (values.empty()) {
        return 0.0;
    }

    sort(values.begin(), values.end());

    const auto index =
        static_cast<size_t>(ceil(p * values.size())) - 1;

    return values[min(index, values.size() - 1)];
}

} // namespace

SensorPipeline::SensorPipeline(PipelineConfig config)
    : config_(config), queue_(config.queue_capacity) {

    if (config_.sensor_count == 0 ||
        config_.worker_count == 0 ||
        config_.queue_capacity == 0 ||
        config_.duration_seconds == 0 ||
        config_.samples_per_sensor_per_second == 0) {

        throw invalid_argument(
            "sensor count, worker count, queue capacity, duration, and rate must be > 0");
    }

    // Guard against accidental configurations that can exhaust memory or create
    // unreasonable numbers of operating-system threads.
    constexpr size_t kMaxThreads = 256;
    constexpr size_t kMaxQueueCapacity = 10'000'000;
    constexpr uint32_t kMaxRatePerSensor = 1'000'000;
    constexpr uint32_t kMaxDurationSeconds = 86'400;

    if (config_.sensor_count > kMaxThreads ||
        config_.worker_count > kMaxThreads ||
        config_.queue_capacity > kMaxQueueCapacity ||
        config_.samples_per_sensor_per_second > kMaxRatePerSensor ||
        config_.duration_seconds > kMaxDurationSeconds) {

        throw invalid_argument("configuration exceeds safety limits");
    }
}

PipelineStats SensorPipeline::run() {
    const auto start = SteadyClock::now();
    const auto deadline =
        start + chrono::seconds(config_.duration_seconds);

    vector<thread> workers;
    vector<thread> sensors;

    workers.reserve(config_.worker_count);
    sensors.reserve(config_.sensor_count);

    // Start consumers first so producers can enqueue immediately.
    for (size_t i = 0; i < config_.worker_count; ++i) {
        workers.emplace_back(&SensorPipeline::worker_loop, this);
    }

    for (size_t i = 0; i < config_.sensor_count; ++i) {
        sensors.emplace_back(
            &SensorPipeline::sensor_loop,
            this,
            static_cast<uint32_t>(i + 1),
            start,
            deadline);
    }

    for (auto& sensor : sensors) {
        sensor.join();
    }

    const auto generation_end = SteadyClock::now();

    // No producer remains, so closing the queue is race-free. Workers continue
    // draining queued packets and exit only once the closed queue is empty.
    queue_.close();

    for (auto& worker : workers) {
        worker.join();
    }

    const auto execution_end = SteadyClock::now();

    vector<double> latencies;
    vector<double> processing_times;

    {
        lock_guard<mutex> lock(metrics_mutex_);
        latencies = latency_samples_ms_;
        processing_times = processing_samples_ms_;
    }

    PipelineStats stats;

    stats.generated = generated_.load();
    stats.enqueued = enqueued_.load();
    stats.rejected = rejected_.load();
    stats.processed = processed_.load();

    stats.pending = queue_.size();
    stats.queue_high_water_mark = queue_.high_water_mark();

    stats.generation_seconds =
        chrono::duration<double>(generation_end - start).count();

    stats.total_execution_seconds =
        chrono::duration<double>(execution_end - start).count();

    // End-to-end throughput includes queue draining; generation rate describes
    // the producer phase. Both denominators are explicitly reported.
    if (stats.total_execution_seconds > 0.0) {
        stats.throughput_packets_per_second =
            static_cast<double>(stats.processed) /
            stats.total_execution_seconds;
    }

    if (stats.generation_seconds > 0.0) {
        stats.generation_rate_packets_per_second =
            static_cast<double>(stats.generated) /
            stats.generation_seconds;
    }

    if (!latencies.empty()) {
        stats.average_latency_ms =
            accumulate(
                latencies.begin(),
                latencies.end(),
                0.0) /
            latencies.size();

        stats.p50_latency_ms =
            percentile(latencies, 0.50);

        stats.p95_latency_ms =
            percentile(latencies, 0.95);

        stats.p99_latency_ms =
            percentile(latencies, 0.99);

        stats.max_latency_ms =
            *max_element(latencies.begin(), latencies.end());
    }

    if (!processing_times.empty()) {
        stats.average_processing_ms =
            accumulate(
                processing_times.begin(),
                processing_times.end(),
                0.0) /
            processing_times.size();
    }

    // These invariants should hold after all producer and worker threads join.
    if (stats.generated != stats.enqueued + stats.rejected) {
        throw runtime_error(
            "packet accounting error: generated != enqueued + rejected");
    }

    if (stats.enqueued != stats.processed + stats.pending) {
        throw runtime_error(
            "packet accounting error: enqueued != processed + pending");
    }

    return stats;
}

void SensorPipeline::sensor_loop(
    uint32_t sensor_id,
    SteadyClock::time_point start,
    SteadyClock::time_point deadline) {

    using namespace chrono;

    const auto interval =
        nanoseconds(
            1'000'000'000LL /
            config_.samples_per_sensor_per_second);

    auto next_sample = start;
    uint64_t local_sequence = 0;

    while (next_sample < deadline) {
        this_thread::sleep_until(next_sample);

        const auto now = SteadyClock::now();

        if (now >= deadline) {
            break;
        }

        SensorPacket packet;

        packet.sequence =
            sequence_.fetch_add(1) + 1;

        packet.sensor_id = sensor_id;

        packet.value =
            sin(static_cast<double>(local_sequence) * 0.05) +
            static_cast<double>(sensor_id) * 0.1;

        packet.created_at = now;

        ++local_sequence;
        generated_.fetch_add(1);

        if (queue_.try_push(move(packet))) {
            enqueued_.fetch_add(1);
        } else {
            // Producers never run after queue closure; a failed push therefore
            // represents queue saturation for this application.
            rejected_.fetch_add(1);
        }

        next_sample += interval;
    }
}

void SensorPipeline::worker_loop() {
    SensorPacket packet;

    while (queue_.wait_pop(packet)) {
        const auto processing_start =
            SteadyClock::now();

        if (config_.processing_delay_us > 0) {
            this_thread::sleep_for(
                chrono::microseconds(
                    config_.processing_delay_us));
        }

        const auto processing_end =
            SteadyClock::now();

        const double processing_ms =
            chrono::duration<double, milli>(
                processing_end - processing_start)
                .count();

        const double latency_ms =
            chrono::duration<double, milli>(
                processing_end - packet.created_at)
                .count();

        {
            lock_guard<mutex> lock(metrics_mutex_);

            processing_samples_ms_.push_back(
                processing_ms);

            latency_samples_ms_.push_back(
                latency_ms);
        }

        processed_.fetch_add(1);
    }
}

} // namespace sensor_pipeline