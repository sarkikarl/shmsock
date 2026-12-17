cmake_minimum_required(VERSION 3.21)

project(shmsock
  VERSION 0.1.0
  DESCRIPTION "Shared-memory sockets for Linux: pair, pub/sub, server/client and queue channels"
  HOMEPAGE_URL "https://github.com/sarkikarl/shmsock"
  LANGUAGES CXX)

if(NOT CMAKE_SYSTEM_NAME STREQUAL "Linux")
  message(FATAL_ERROR
    "shmsock uses Linux-only APIs (futex, /dev/shm, O_TMPFILE) and builds on Linux only.")
endif()

include(GNUInstallDirs)

# --- options ---------------------------------------------------------------------------------
option(SHMSOCK_BUILD_TESTS "Build the C++ tests (needs GoogleTest)" ${PROJECT_IS_TOP_LEVEL})
option(SHMSOCK_BUILD_EXAMPLES "Build the C++ examples" ${PROJECT_IS_TOP_LEVEL})
option(SHMSOCK_BUILD_BENCHMARKS "Build the benchmark" ${PROJECT_IS_TOP_LEVEL})
option(SHMSOCK_BUILD_TOOLS "Build the shmsock command-line tool" ${PROJECT_IS_TOP_LEVEL})
option(SHMSOCK_BUILD_PYTHON "Build the Python extension module (needs nanobind)" OFF)
option(SHMSOCK_INSTALL "Generate install rules for the C++ library" ${PROJECT_IS_TOP_LEVEL})
option(SHMSOCK_WERROR "Treat compiler warnings as errors" OFF)
set(SHMSOCK_SANITIZE "" CACHE STRING
  "Sanitizers for shmsock's own targets, e.g. 'address;undefined' or 'thread'")

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type" FORCE)
endif()

find_package(Threads REQUIRED)

# --- flags for shmsock's own targets (never forced on users of the library) -----------------
add_library(shmsock_build_flags INTERFACE)
target_compile_options(shmsock_build_flags INTERFACE
  -Wall -Wextra -Wpedantic -Wshadow -Wconversion -Wsign-conversion -Wnon-virtual-dtor
  -Wcast-align -Wformat=2 -Wimplicit-fallthrough)
if(SHMSOCK_WERROR)
  target_compile_options(shmsock_build_flags INTERFACE -Werror)
endif()
if(SHMSOCK_SANITIZE)
  list(JOIN SHMSOCK_SANITIZE "," shmsock_sanitizers)
  target_compile_options(shmsock_build_flags INTERFACE
    -fsanitize=${shmsock_sanitizers} -fno-omit-frame-pointer -fno-sanitize-recover=all)
  target_link_options(shmsock_build_flags INTERFACE -fsanitize=${shmsock_sanitizers})
endif()

# --- the library -----------------------------------------------------------------------------
configure_file(cmake/version.hpp.in
  "${PROJECT_BINARY_DIR}/generated/include/shmsock/version.hpp" @ONLY)

add_library(shmsock
  src/socket.cpp
  src/inspect.cpp
  src/detail/ring.cpp
  src/detail/segment.cpp
  src/detail/shm_file.cpp
  src/detail/socket_impl.cpp
  src/detail/sys.cpp)
add_library(shmsock::shmsock ALIAS shmsock)

target_compile_features(shmsock PUBLIC cxx_std_20)
set_target_properties(shmsock PROPERTIES
  CXX_EXTENSIONS OFF
  POSITION_INDEPENDENT_CODE ON
  VERSION ${PROJECT_VERSION}
  SOVERSION ${PROJECT_VERSION_MAJOR}.${PROJECT_VERSION_MINOR})
target_include_directories(shmsock
  PUBLIC
    $<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}/include>
    $<BUILD_INTERFACE:${PROJECT_BINARY_DIR}/generated/include>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
  PRIVATE
    ${PROJECT_SOURCE_DIR}/src)
target_link_libraries(shmsock
  PUBLIC Threads::Threads
  PRIVATE $<BUILD_INTERFACE:shmsock_build_flags>)

# --- everything else -------------------------------------------------------------------------
if(SHMSOCK_BUILD_TOOLS)
  add_subdirectory(tools)
endif()
if(SHMSOCK_BUILD_EXAMPLES)
  add_subdirectory(examples/cpp)
endif()
if(SHMSOCK_BUILD_BENCHMARKS)
  add_subdirectory(bench)
endif()
if(SHMSOCK_BUILD_PYTHON)
  add_subdirectory(python)
endif()
if(SHMSOCK_BUILD_TESTS)
  enable_testing()
  add_subdirectory(tests/cpp)
endif()

# --- install / find_package(shmsock) ---------------------------------------------------------
if(SHMSOCK_INSTALL)
  include(CMakePackageConfigHelpers)
  set(shmsock_cmake_dir "${CMAKE_INSTALL_LIBDIR}/cmake/shmsock")

  install(TARGETS shmsock EXPORT shmsockTargets
    ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
    LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
    RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
    INCLUDES DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
  install(DIRECTORY include/shmsock DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
  install(FILES "${PROJECT_BINARY_DIR}/generated/include/shmsock/version.hpp"
    DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}/shmsock)
  install(EXPORT shmsockTargets NAMESPACE shmsock:: DESTINATION ${shmsock_cmake_dir})

  configure_package_config_file(cmake/shmsockConfig.cmake.in
    "${PROJECT_BINARY_DIR}/shmsockConfig.cmake"
    INSTALL_DESTINATION ${shmsock_cmake_dir})
  # 0.x releases may change the API between minor versions.
  write_basic_package_version_file("${PROJECT_BINARY_DIR}/shmsockConfigVersion.cmake"
    COMPATIBILITY SameMinorVersion)
  install(FILES
    "${PROJECT_BINARY_DIR}/shmsockConfig.cmake"
    "${PROJECT_BINARY_DIR}/shmsockConfigVersion.cmake"
    DESTINATION ${shmsock_cmake_dir})
endif()
