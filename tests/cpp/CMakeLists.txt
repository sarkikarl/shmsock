find_package(GTest CONFIG QUIET)
if(NOT GTest_FOUND)
  find_package(GTest REQUIRED)  # FindGTest module: system packages without a config file
endif()

add_executable(shmsock_tests
  test_units.cpp
  test_pair.cpp
  test_pubsub.cpp
  test_queue.cpp
  test_server.cpp
  test_zero_copy.cpp
  test_lifecycle.cpp
  test_listener.cpp
  test_inspect.cpp
  test_stress.cpp)

# Machine-wide cleanup (remove_stale_channels) would race with tests that leave stale channels
# behind on purpose, so it gets its own executable that ctest runs alone.
add_executable(shmsock_sweep_tests test_sweep.cpp)

foreach(target shmsock_tests shmsock_sweep_tests)
  target_link_libraries(${target} PRIVATE
    shmsock::shmsock GTest::gtest GTest::gtest_main shmsock_build_flags)
  # White-box tests use the private headers in src/.
  target_include_directories(${target} PRIVATE ${PROJECT_SOURCE_DIR}/src)
  set_target_properties(${target} PROPERTIES CXX_EXTENSIONS OFF)
endforeach()

include(GoogleTest)
# Each test runs in its own process; channel names include the pid, so ctest -j is safe.
gtest_discover_tests(shmsock_tests
  DISCOVERY_MODE PRE_TEST
  PROPERTIES TIMEOUT 120)
gtest_discover_tests(shmsock_sweep_tests
  DISCOVERY_MODE PRE_TEST
  PROPERTIES TIMEOUT 120 RUN_SERIAL TRUE)
