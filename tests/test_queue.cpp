#include "sensor_pipeline/bounded_queue.hpp"
#include "sensor_pipeline/pipeline.hpp"

#include <chrono>
#include <iostream>
#include <stdexcept>
#include <thread>

using namespace std;

namespace {

void require(bool condition, const char* message) {
    if (!condition) {
        throw runtime_error(message);
    }
}

void test_queue_capacity_fifo_and_high_water() {
    sensor_pipeline::BoundedQueue<int> queue(2);

    require(queue.try_push(10), "first push should succeed");
    require(queue.try_push(20), "second push should succeed");
    require(!queue.try_push(30), "push beyond capacity should fail");
    require(queue.high_water_mark() == 2, "high-water mark should be two");

    int value = 0;

    require(
        queue.wait_pop(value) && value == 10,
        "queue should preserve FIFO order (10)"
    );

    require(
        queue.wait_pop(value) && value == 20,
        "queue should preserve FIFO order (20)"
    );
}

void test_blocking_pop_and_close_drain() {
    sensor_pipeline::BoundedQueue<int> queue(4);

    require(queue.try_push(41), "push before close should succeed");

    queue.close();

    int value = 0;

    require(
        queue.wait_pop(value) && value == 41,
        "closed queue should still drain existing items"
    );

    require(
        !queue.wait_pop(value),
        "closed and empty queue should return false"
    );

    require(
        !queue.try_push(42),
        "push after close should fail"
    );
}

void test_blocking_consumer_wakeup() {
    sensor_pipeline::BoundedQueue<int> queue(2);

    int value = 0;

    thread producer([&queue] {
        this_thread::sleep_for(
            chrono::milliseconds(20)
        );

        queue.try_push(42);
        queue.close();
    });

    const bool received =
        queue.wait_pop(value) && value == 42;

    const bool closed_empty =
        !queue.wait_pop(value);

    producer.join();

    require(
        received && closed_empty,
        "consumer should wake when producer pushes and closes"
    );
}

void test_pipeline_accounting_and_shutdown() {
    sensor_pipeline::PipelineConfig config;

    config.sensor_count = 2;
    config.worker_count = 2;
    config.queue_capacity = 256;
    config.duration_seconds = 1;
    config.samples_per_sensor_per_second = 20;
    config.processing_delay_us = 0;

    const auto stats =
        sensor_pipeline::SensorPipeline(config).run();

    require(
        stats.generated == stats.enqueued + stats.rejected,
        "generated packet accounting invariant failed"
    );

    require(
        stats.enqueued == stats.processed + stats.pending,
        "enqueued packet accounting invariant failed"
    );

    require(
        stats.pending == 0,
        "queue should be drained after shutdown"
    );

    require(
        stats.processed > 0,
        "pipeline should process packets"
    );

    require(
        stats.generation_seconds >= 0.90 &&
        stats.generation_seconds < 2.0,
        "one-second generation duration is outside a reasonable scheduling tolerance"
    );

    require(
        stats.p99_latency_ms >= 0.0,
        "latency percentile should be non-negative"
    );

    require(
        stats.queue_high_water_mark <= config.queue_capacity,
        "queue high-water mark must not exceed capacity"
    );
}

void test_invalid_configuration() {
    sensor_pipeline::PipelineConfig config;

    config.worker_count = 0;

    bool threw = false;

    try {
        sensor_pipeline::SensorPipeline pipeline(config);
    }
    catch (const invalid_argument&) {
        threw = true;
    }

    require(
        threw,
        "zero worker count should be rejected"
    );
}

} // namespace

int main() {
    try {
        test_queue_capacity_fifo_and_high_water();
        test_blocking_pop_and_close_drain();
        test_blocking_consumer_wakeup();
        test_pipeline_accounting_and_shutdown();
        test_invalid_configuration();

        cout << "All unit and integration tests passed.\n";

        return 0;
    }
    catch (const exception& error) {
        cerr << "Test failure: " << error.what() << '\n';

        return 1;
    }
}
