# Real-Time Sensor Data Pipeline (C++17)

A multithreaded sensor-data pipeline demonstrating C++17 systems programming, producer-consumer concurrency, bounded buffering, graceful shutdown, and performance measurement. Sensors are simulated, so no physical hardware is required.

## Features

- Configurable simulated sensor count and per-sensor sample rate
- Timestamped packets with sensor ID, sequence number, and sample value
- Bounded, thread-safe FIFO queue using `std::mutex` and `std::condition_variable`
- Configurable worker thread count
- Graceful shutdown: stop producers, close queue, drain queued packets, join workers
- Packet accounting with generated, enqueued, rejected, processed, and pending counts
- Queue high-water mark
- Generation duration and total execution duration reported separately
- End-to-end latency: average, P50, P95, P99, and maximum
- Average worker processing duration
- CMake build and CTest unit/integration tests
- Windows/MSVC and Linux/GCC-oriented build configuration

## Architecture

```text
+----------------+   +----------------+
| Sensor 1       |   | Sensor N       |
| producer thread|   | producer thread|
+-------+--------+   +--------+-------+
        |                     |
        +----------+----------+
                   v
        +---------------------+
        | Bounded FIFO Queue  |
        | capacity + metrics  |
        +----------+----------+
                   |
          +--------+--------+
          v                 v
   +-------------+   +-------------+
   | Worker 1    |   | Worker N    |
   | process     |   | process     |
   +------+------+   +------+------+ 
          |                 |
          +--------+--------+
                   v
        +---------------------+
        | Latency and runtime |
        | statistics         |
        +---------------------+
```

## Requirements

- C++17 compiler: Visual Studio 2022/2026 MSVC, GCC 9+, or a compatible Clang toolchain
- CMake 3.16+
- CMake-supported build tool (Visual Studio, Ninja, or Make)

No third-party C++ libraries are required.

## Build on Windows with VS Code and Visual Studio

1. Install Visual Studio Community with **Desktop development with C++**, including MSVC, Windows SDK, and CMake tools.
2. Install VS Code and the Microsoft C/C++ extension.
3. Open **Developer PowerShell for VS** or **Developer Command Prompt for VS**.
4. Navigate to the extracted project directory and open VS Code with `code .`.
5. In the VS Code terminal, run:

```powershell
cmake -S . -B build
cmake --build build --config Release
```

Run the application:

```powershell
.\build\Release\sensor_pipeline.exe --duration 10
```

Run tests:

```powershell
ctest --test-dir build -C Release --output-on-failure
```

## Build on Linux

Install a C++17 compiler, CMake, and build tools. For Debian/Ubuntu:

```bash
sudo apt update
sudo apt install build-essential cmake
```

Build and test:

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
ctest --test-dir build --output-on-failure
```

Run:

```bash
./build/sensor_pipeline --duration 10
```

## CLI options

```text
--sensors N      Number of simulated sensor producer threads (default: 3)
--workers N      Number of packet-processing worker threads (default: 2)
--queue N        Maximum queue capacity (default: 1024)
--duration N     Producer generation duration in seconds (default: 10)
--rate N         Samples per second per sensor (default: 100)
--delay-us N     Simulated worker delay in microseconds (default: 100)
--help           Display usage
```

Example:

```powershell
.\build\Release\sensor_pipeline.exe --sensors 6 --workers 4 --queue 128 --rate 500 --duration 10 --delay-us 100
```

## Understanding the metrics

- **Generation duration:** elapsed time from the common producer start reference until all producer threads have stopped. It should be close to the configured duration, subject to OS scheduling.
- **Total execution duration:** time from pipeline start until all queued work has been drained and all worker threads have exited.
- **Generated:** packets created by sensor producers.
- **Enqueued:** packets successfully inserted into the bounded queue.
- **Rejected (full):** generated packets rejected because the bounded queue could not accept them. Producers do not run after queue closure.
- **Processed:** packets completed by workers.
- **Pending:** packets still in the queue after worker shutdown; expected to be zero after graceful drain.
- **Generation rate:** generated packets divided by generation duration.
- **Processing throughput:** processed packets divided by total execution duration, including queue draining.
- **End-to-end latency:** packet creation timestamp to completion of worker processing. It includes queue waiting and simulated processing.
- **Processing duration:** time spent inside the worker processing section, including the configured simulated delay and scheduler effects.
- **Queue high-water mark:** maximum number of packets simultaneously held in the queue.

The simulated `sleep_for` delay is not a real-time guarantee. Operating-system scheduling and timer granularity can make actual measured processing duration longer than the configured delay, especially for very short delays on Windows.

## Packet accounting invariants

After producers and workers have completed:

```text
Generated = Enqueued + Rejected
Enqueued = Processed + Pending
```

The application checks these invariants before reporting successful completion. With graceful queue draining, pending should be zero.

## Benchmark experiments

Run each command multiple times under similar system load. Record the actual output; do not assume a particular performance result.

### A. Baseline

```powershell
.\build\Release\sensor_pipeline.exe --sensors 3 --workers 2 --queue 1024 --rate 100 --duration 10 --delay-us 100
```

### B. High input load

```powershell
.\build\Release\sensor_pipeline.exe --sensors 6 --workers 2 --queue 128 --rate 500 --duration 10 --delay-us 100
```

### C. Worker scaling

```powershell
.\build\Release\sensor_pipeline.exe --sensors 6 --workers 2 --queue 128 --rate 500 --duration 10 --delay-us 100
.\build\Release\sensor_pipeline.exe --sensors 6 --workers 4 --queue 128 --rate 500 --duration 10 --delay-us 100
```

### D. Queue capacity comparison

```powershell
.\build\Release\sensor_pipeline.exe --sensors 6 --workers 2 --queue 128 --rate 500 --duration 10
.\build\Release\sensor_pipeline.exe --sensors 6 --workers 2 --queue 2048 --rate 500 --duration 10
```

### E. Processing delay comparison

```powershell
.\build\Release\sensor_pipeline.exe --sensors 3 --workers 2 --queue 1024 --rate 100 --duration 10 --delay-us 0
.\build\Release\sensor_pipeline.exe --sensors 3 --workers 2 --queue 1024 --rate 100 --duration 10 --delay-us 500
```

## Project structure

```text
sensor-pipeline/
├── CMakeLists.txt
├── README.md
├── include/
│   └── sensor_pipeline/
│       ├── bounded_queue.hpp
│       ├── pipeline.hpp
│       └── sensor_packet.hpp
├── src/
│   ├── main.cpp
│   └── pipeline.cpp
└── tests/
    └── test_queue.cpp
```

## Limitations and engineering notes

- Sensors are simulated; no physical sensor, UART, SPI, I2C, CAN, or hardware driver is connected.
- The program is a portable user-space simulation, not a hard real-time system.
- `std::this_thread::sleep_for` is subject to OS scheduling and timer granularity.
- Latency samples are retained in memory to calculate percentiles; very long/high-rate runs can consume substantial memory.
- Benchmarks are machine- and load-dependent. Compare repeated runs and report the environment and configuration.

## License

Add a license before public distribution if you intend to grant reuse rights. Until then, all rights are reserved by the repository owner.
