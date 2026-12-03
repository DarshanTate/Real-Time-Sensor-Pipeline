#include "sensor_pipeline/pipeline.hpp"

#include <cstdlib>
#include <iomanip>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <string>

namespace {

void usage(const char* exe) {
    std::cout << "Usage: " << exe
              << " [--sensors N] [--workers N] [--queue N] [--duration N]"
                 " [--rate N] [--delay-us N] [--help]\n";
}

std::uint32_t number(const std::string& value, const std::string& option) {
    if (value.empty() || value.front() == '-') {
        throw std::invalid_argument("invalid value for " + option + ": " + value);
    }
    std::size_t used = 0;
    const auto n = std::stoull(value, &used);
    if (used != value.size() || n > std::numeric_limits<std::uint32_t>::max()) {
        throw std::invalid_argument("invalid value for " + option + ": " + value);
    }
    return static_cast<std::uint32_t>(n);
}

} // namespace

int main(int argc, char* argv[]) {
    sensor_pipeline::PipelineConfig config;
    try {
        for (int i = 1; i < argc; ++i) {
            const std::string arg = argv[i];
            if (arg == "--help") {
                usage(argv[0]);
                return EXIT_SUCCESS;
            }
            if (i + 1 >= argc) {
                throw std::invalid_argument("missing value for " + arg);
            }
            const auto value = number(argv[++i], arg);
            if (arg == "--sensors") config.sensor_count = value;
            else if (arg == "--workers") config.worker_count = value;
            else if (arg == "--queue") config.queue_capacity = value;
            else if (arg == "--duration") config.duration_seconds = value;
            else if (arg == "--rate") config.samples_per_sensor_per_second = value;
            else if (arg == "--delay-us") config.processing_delay_us = value;
            else throw std::invalid_argument("unknown option: " + arg);
        }

        std::cout << "Starting sensor pipeline: " << config.sensor_count << " sensor(s), "
                  << config.worker_count << " worker(s), queue " << config.queue_capacity
                  << ", duration " << config.duration_seconds << " s, rate "
                  << config.samples_per_sensor_per_second << " samples/s/sensor\n\n";

        const auto stats = sensor_pipeline::SensorPipeline(config).run();
        std::cout << std::fixed << std::setprecision(3)
                  << "========== Pipeline Results ==========\n"
                  << "Generation duration       : " << stats.generation_seconds << " s\n"
                  << "Total execution duration  : " << stats.total_execution_seconds << " s\n"
                  << "Packets generated         : " << stats.generated << '\n'
                  << "Packets enqueued          : " << stats.enqueued << '\n'
                  << "Packets rejected (full)   : " << stats.rejected << '\n'
                  << "Packets processed         : " << stats.processed << '\n'
                  << "Packets pending           : " << stats.pending << '\n'
                  << "Queue high-water mark     : " << stats.queue_high_water_mark << '\n'
                  << "Generation rate           : " << stats.generation_rate_packets_per_second
                  << " packets/s\n"
                  << "Processing throughput     : " << stats.throughput_packets_per_second
                  << " packets/s\n"
                  << "Average end-to-end latency: " << stats.average_latency_ms << " ms\n"
                  << "P50 latency               : " << stats.p50_latency_ms << " ms\n"
                  << "P95 latency               : " << stats.p95_latency_ms << " ms\n"
                  << "P99 latency               : " << stats.p99_latency_ms << " ms\n"
                  << "Maximum latency            : " << stats.max_latency_ms << " ms\n"
                  << "Average processing time   : " << stats.average_processing_ms << " ms\n"
                  << "======================================\n";
    } catch (const std::exception& error) {
        std::cerr << "Error: " << error.what() << '\n';
        usage(argv[0]);
        return EXIT_FAILURE;
    }
    return EXIT_SUCCESS;
}
