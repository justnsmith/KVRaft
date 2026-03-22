cmake_minimum_required(VERSION 3.20)
project(kv_metrics LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

add_library(kv_metrics STATIC
    src/metrics.cpp
    src/metrics_server.cpp
)

target_include_directories(kv_metrics
    PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}/include
)

target_compile_options(kv_metrics
    PRIVATE
        -Wall -Wextra -Wpedantic
)

# Canonical target for consumers
add_library(kv::metrics ALIAS kv_metrics)
