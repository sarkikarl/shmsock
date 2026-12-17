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

target_link_libraries(shmsock_tests PRIVATE
  shmsock::shmsock GTest::gtest GTest::gtest_main shmsock_build_flags)
# White-box tests use the private headers in src/.
target_include_directories(shmsock_tests PRIVATE ${PROJECT_SOURCE_DIR}/src)
set_target_properties(shmsock_tests PROPERTIES CXX_EXTENSIONS OFF)

include(GoogleTest)
# Each test runs in its own process; channel names include the pid, so ctest -j is safe.
gtest_discover_tests(shmsock_tests
  DISCOVERY_MODE PRE_TEST
  PROPERTIES TIMEOUT 120)
