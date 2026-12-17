# The Python extension module shmsock._core (built by `pip install .` through scikit-build-core).
find_package(Python 3.10 REQUIRED COMPONENTS Interpreter Development.Module)

if(NOT nanobind_ROOT)
  execute_process(
    COMMAND "${Python_EXECUTABLE}" -m nanobind --cmake_dir
    OUTPUT_STRIP_TRAILING_WHITESPACE
    OUTPUT_VARIABLE nanobind_ROOT
    RESULT_VARIABLE nanobind_found)
  if(NOT nanobind_found EQUAL 0)
    message(FATAL_ERROR
      "nanobind not found for ${Python_EXECUTABLE}: run `pip install nanobind` or build with "
      "`pip install .`, which installs it automatically.")
  endif()
endif()
find_package(nanobind CONFIG REQUIRED)

nanobind_add_module(_core NB_STATIC src/bindings.cpp)
set_target_properties(_core PROPERTIES CXX_EXTENSIONS OFF)
target_link_libraries(_core PRIVATE shmsock::shmsock shmsock_build_flags)
# Our warning flags are for our code: treat nanobind's and Python's headers as system headers.
target_include_directories(_core SYSTEM PRIVATE "${NB_DIR}/include" ${Python_INCLUDE_DIRS})

# pip install . / pip install -e . puts the module into the shmsock package.
install(TARGETS _core LIBRARY DESTINATION shmsock)
