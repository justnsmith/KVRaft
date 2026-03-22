cmake_minimum_required(VERSION 3.20)
project(kv_distributed LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# Source files
set(DISTRIBUTED_SOURCES
    replication/log_entry.cpp
    replication/log_shipper.cpp
    replication/raft_rpc.cpp
    replication/raft_node.cpp
    replication/leader.cpp
    replication/follower.cpp
    failure/heartbeat.cpp
    membership/node_registry.cpp
    persistence/raft_persistence.cpp
    persistence/cluster_persistence.cpp
    persistence/snapshot.cpp
    server/tcp_server.cpp
)

# Create static library
add_library(kv_distributed STATIC ${DISTRIBUTED_SOURCES})

target_include_directories(kv_distributed
    PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}/include
)

target_link_libraries(kv_distributed
    PUBLIC
        kv::metrics
)

target_compile_options(kv_distributed
    PRIVATE
        -Wall -Wextra -Wpedantic
)

# Canonical target for consumers
add_library(kv::distributed ALIAS kv_distributed)

# ── Tests ─────────────────────────────────────────────────────────────────────

enable_testing()

add_executable(kv_distributed_tests
    tests/main.cpp
    tests/test_raft_vote.cpp
    tests/test_raft_append_entries.cpp
    tests/test_raft_serialization.cpp
    tests/test_raft_snapshot.cpp
)

target_include_directories(kv_distributed_tests
    PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/include
        ${CMAKE_SOURCE_DIR}/engine/include   # for test_framework.h
)

target_link_libraries(kv_distributed_tests
    PRIVATE
        kv_distributed
        kv_engine_core   # provides TestFramework and its implementation
)

target_compile_options(kv_distributed_tests
    PRIVATE
        -Wall -Wextra -Wpedantic
)

add_test(
    NAME kv_distributed_tests
    COMMAND kv_distributed_tests
)

# ── Chaos / Fault Tolerance Tests ─────────────────────────────────────────────

add_executable(kv_chaos_tests
    tests/test_chaos.cpp
)

target_include_directories(kv_chaos_tests
    PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/include
        ${CMAKE_SOURCE_DIR}/engine/include   # for test_framework.h
)

target_link_libraries(kv_chaos_tests
    PRIVATE
        kv_distributed
        kv_engine_core
)

target_compile_options(kv_chaos_tests
    PRIVATE
        -Wall -Wextra -Wpedantic
)

add_test(
    NAME kv_chaos_tests
    COMMAND kv_chaos_tests
)
