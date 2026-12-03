#pragma once

#include "sensor_pipeline/bounded_queue.hpp"
#include "sensor_pipeline/sensor_packet.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <vector>

namespace sensor_pipeline {

struct PipelineConfig {
    std::size_t sensor_count{3};
    std::size_t worker_count{2};
    std::size_t queue_capacity{1024};
    std::uint32_t duration_seconds{10};
    std::uint32_t samples_per_sensor_per_second{100};
    std::uint32_t processing_delay_us{100};
};

struct PipelineStats {
    std::uint64_t generated{0};
    std::uint64_t enqueued{0};
    std::uint64_t rejected{0};
    std::uint64_t processed{0};
    std::uint64_t pending{0};
    std::size_t queue_high_water_mark{0};

    double generation_seconds{0.0};
    double total_execution_seconds{0.0};
    double generation_rate_packets_per_second{0.0};
    double throughput_packets_per_second{0.0};

    double average_latency_ms{0.0};
    double p50_latency_ms{0.0};
    double p95_latency_ms{0.0};
    double p99_latency_ms{0.0};
    double max_latency_ms{0.0};
    double average_processing_ms{0.0};
};

class SensorPipeline {
public:
    explicit SensorPipeline(PipelineConfig config);
    PipelineStats run();

private:
    PipelineConfig config_;
    BoundedQueue<SensorPacket> queue_;

    std::atomic<std::uint64_t> generated_{0};
    std::atomic<std::uint64_t> enqueued_{0};
    std::atomic<std::uint64_t> rejected_{0};
    std::atomic<std::uint64_t> processed_{0};
    std::atomic<std::uint64_t> sequence_{0};

    std::vector<double> latency_samples_ms_;
    std::vector<double> processing_samples_ms_;
    std::mutex metrics_mutex_;

    void sensor_loop(std::uint32_t sensor_id,
                     SteadyClock::time_point start,
                     SteadyClock::time_point deadline);
    void worker_loop();
};

} // namespace sensor_pipeline
