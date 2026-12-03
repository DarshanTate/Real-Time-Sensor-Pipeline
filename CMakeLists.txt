cmake_minimum_required(VERSION 3.16)
project(sensor_pipeline VERSION 1.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

option(SENSOR_PIPELINE_BUILD_TESTS "Build unit and integration tests" ON)

find_package(Threads REQUIRED)

add_library(sensor_pipeline_core
    src/pipeline.cpp
)
target_include_directories(sensor_pipeline_core PUBLIC include)
target_link_libraries(sensor_pipeline_core PUBLIC Threads::Threads)

if(MSVC)
    target_compile_options(sensor_pipeline_core PRIVATE /W4 /permissive-)
else()
    target_compile_options(sensor_pipeline_core PRIVATE -Wall -Wextra -Wpedantic)
endif()

add_executable(sensor_pipeline src/main.cpp)
target_link_libraries(sensor_pipeline PRIVATE sensor_pipeline_core)

if(SENSOR_PIPELINE_BUILD_TESTS)
    enable_testing()
    add_executable(sensor_pipeline_tests tests/test_queue.cpp)
    target_link_libraries(sensor_pipeline_tests PRIVATE sensor_pipeline_core)
    add_test(NAME sensor_pipeline_tests COMMAND sensor_pipeline_tests)
endif()
