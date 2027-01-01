include(FetchContent)
FetchContent_Declare(googletest
  URL https://github.com/google/googletest/archive/refs/tags/v1.15.2.tar.gz
  URL_HASH SHA256=7b42b4d6ed48810c5362c265a17faebe90dc2373c885e5216439d37927f02926
  DOWNLOAD_EXTRACT_TIMESTAMP ON)
set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(googletest)
include(GoogleTest)

function(mk_test name)
  add_executable(${name} ${name}.cpp)
  target_link_libraries(${name} PRIVATE ${ARGN} GTest::gmock GTest::gtest_main)
  if(MK_SANITIZE MATCHES "thread")
    # Newer kernels place memory where GCC 13's ThreadSanitizer cannot cope.
    # "setarch -R" turns address randomisation off for the test program only.
    set_target_properties(${name} PROPERTIES CROSSCOMPILING_EMULATOR "setarch;-R")
  endif()
  gtest_discover_tests(${name} DISCOVERY_TIMEOUT 60 PROPERTIES TIMEOUT 120)
endfunction()

mk_test(common_test mk_storage)
mk_test(record_test mk_storage)
mk_test(log_test mk_storage)
mk_test(disk_fault_test mk_storage ${CMAKE_DL_LIBS})
mk_test(power_failure_test mk_storage ${CMAKE_DL_LIBS})
mk_test(protocol_test mk_protocol)
mk_test(server_test mk_network)
mk_test(topic_manager_test mk_broker)
mk_test(offset_store_test mk_broker)
mk_test(group_coordinator_test mk_broker)
mk_test(follower_progress_test mk_broker)
mk_test(broker_test mk_broker)
mk_test(client_test mk_broker mk_client)
mk_test(end_to_end_test mk_broker mk_client)
mk_test(replication_test mk_broker mk_client)

# These start the real server program and kill it.
foreach(name crash_test replication_crash_test)
  mk_test(${name} mk_client)
  target_compile_definitions(${name} PRIVATE MK_SERVER_PATH="$<TARGET_FILE:minikafka-server>")
  add_dependencies(${name} minikafka-server)
endforeach()
