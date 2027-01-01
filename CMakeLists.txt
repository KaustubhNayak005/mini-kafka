cmake_minimum_required(VERSION 3.22)
project(mini_kafka VERSION 1.0.0 LANGUAGES CXX)

if(NOT CMAKE_SYSTEM_NAME STREQUAL "Linux")
  message(FATAL_ERROR "mini-kafka uses epoll and sendfile, so it only builds on Linux (WSL2 works).")
endif()

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type" FORCE)
endif()

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

option(MK_BUILD_TESTS "Build the tests" ON)
option(MK_BUILD_BENCH "Build the benchmark" ON)
option(MK_BUILD_FUZZERS "Build the fuzzers (needs Clang)" OFF)
option(MK_WERROR "Treat compiler warnings as errors" OFF)
set(MK_SANITIZE "" CACHE STRING "Sanitizers to build with: 'address,undefined' or 'thread'")

add_compile_options(-Wall -Wextra -Wpedantic -Wshadow -Wnon-virtual-dtor -Woverloaded-virtual)
if(MK_WERROR)
  add_compile_options(-Werror)
endif()
if(MK_SANITIZE)
  add_compile_options(-fsanitize=${MK_SANITIZE} -fno-omit-frame-pointer -fno-sanitize-recover=all)
  add_link_options(-fsanitize=${MK_SANITIZE})
endif()

if(MK_BUILD_FUZZERS)
  # Lets the fuzzer see which code an input reaches.
  add_compile_options(-fsanitize=fuzzer-no-link)
endif()

find_package(Threads REQUIRED)

add_library(mk_storage STATIC
  src/common/crc32c.cpp
  src/common/error.cpp
  src/common/file.cpp
  src/storage/log.cpp
  src/storage/record.cpp
  src/storage/segment.cpp)
target_include_directories(mk_storage PUBLIC src ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(mk_storage PUBLIC Threads::Threads)

add_library(mk_protocol STATIC src/protocol/messages.cpp)
target_link_libraries(mk_protocol PUBLIC mk_storage)

add_library(mk_network STATIC src/network/server.cpp src/network/worker_pool.cpp)
target_link_libraries(mk_network PUBLIC mk_storage)

add_library(mk_client STATIC
  client/client.cpp
  client/consumer.cpp
  client/producer.cpp)
target_link_libraries(mk_client PUBLIC mk_protocol)

add_library(mk_broker STATIC
  src/broker/broker.cpp
  src/broker/follower.cpp
  src/broker/follower_progress.cpp
  src/broker/group_coordinator.cpp
  src/broker/offset_store.cpp
  src/broker/topic_manager.cpp)
# To its leader, a follower is a client like any other.
target_link_libraries(mk_broker PUBLIC mk_protocol mk_network PRIVATE mk_client)

add_executable(minikafka-server src/server/main.cpp)
target_link_libraries(minikafka-server PRIVATE mk_broker)

add_executable(minikafka cli/main.cpp)
target_link_libraries(minikafka PRIVATE mk_client)

if(MK_BUILD_BENCH)
  add_executable(minikafka-bench bench/main.cpp)
  target_link_libraries(minikafka-bench PRIVATE mk_client)
  add_executable(minikafka-experiments bench/experiments.cpp)
  target_link_libraries(minikafka-experiments PRIVATE mk_broker mk_client)
endif()

if(MK_BUILD_FUZZERS)
  foreach(fuzzer protocol_fuzzer recovery_fuzzer)
    add_executable(${fuzzer} fuzz/${fuzzer}.cpp)
    target_link_libraries(${fuzzer} PRIVATE mk_protocol)
    target_link_options(${fuzzer} PRIVATE -fsanitize=fuzzer)
  endforeach()
endif()

if(MK_BUILD_TESTS)
  enable_testing()
  add_subdirectory(tests)
endif()
