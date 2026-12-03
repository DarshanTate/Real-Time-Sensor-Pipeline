#pragma once
#include <chrono>
#include <cstdint>
namespace sensor_pipeline {
using SteadyClock = std::chrono::steady_clock;
struct SensorPacket {
    std::uint64_t sequence{0};
    std::uint32_t sensor_id{0};
    double value{0.0};
    SteadyClock::time_point created_at{};
};
}
