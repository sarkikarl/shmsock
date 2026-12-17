add_executable(shmsock_cli shmsock_cli.cpp)
set_target_properties(shmsock_cli PROPERTIES OUTPUT_NAME shmsock CXX_EXTENSIONS OFF)
target_link_libraries(shmsock_cli PRIVATE shmsock::shmsock shmsock_build_flags)

if(SKBUILD)
  # pip install: put the tool next to the Python package's scripts.
  install(TARGETS shmsock_cli RUNTIME DESTINATION "${SKBUILD_SCRIPTS_DIR}")
elseif(SHMSOCK_INSTALL)
  install(TARGETS shmsock_cli RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR})
endif()
