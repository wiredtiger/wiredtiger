
include(${CMAKE_SOURCE_DIR}/cmake/helpers.cmake)

# Create the common test utility library for the model.
add_library(wiredtiger_model_test_common SHARED
   common/subprocess.cpp
   common/util.cpp
   common/wiredtiger_util.cpp
)
target_include_directories(wiredtiger_model_test_common PUBLIC common/include)
target_include_directories(wiredtiger_model_test_common
    PRIVATE
        ${CMAKE_SOURCE_DIR}/src/include
        ${CMAKE_SOURCE_DIR}/test/utility
        ${CMAKE_BINARY_DIR}/config
)
target_link_libraries(wiredtiger_model_test_common wiredtiger_model wt::wiredtiger test_util)

# Build tests.
create_test_executable(test_model_basic
    SOURCES model_basic/main.cpp
    LIBS wiredtiger_model wiredtiger_model_test_common
    CXX NO_TEST_UTIL
)
create_test_executable(test_model_checkpoint
    SOURCES model_checkpoint/main.cpp
    LIBS wiredtiger_model wiredtiger_model_test_common
    CXX NO_TEST_UTIL
)
create_test_executable(test_model_rts
    SOURCES model_rts/main.cpp
    LIBS wiredtiger_model wiredtiger_model_test_common
    CXX NO_TEST_UTIL
)
create_test_executable(test_model_transaction
    SOURCES model_transaction/main.cpp
    LIBS wiredtiger_model wiredtiger_model_test_common
    CXX NO_TEST_UTIL
)
create_test_executable(test_model_workload
    SOURCES model_workload/main.cpp
    LIBS wiredtiger_model wiredtiger_model_test_common
    CXX NO_TEST_UTIL
)
if(TARGET wiredtiger_palite)
    add_dependencies(test_model_workload wiredtiger_palite)
    target_compile_definitions(test_model_workload PRIVATE HAVE_PALITE)
endif()

# The test script.
add_custom_command(
    OUTPUT ${CMAKE_CURRENT_BINARY_DIR}/test_model.sh
    COMMAND ${CMAKE_COMMAND} -E copy
        ${CMAKE_CURRENT_SOURCE_DIR}/test_model.sh
        ${CMAKE_CURRENT_BINARY_DIR}/test_model.sh
    DEPENDS test_model.sh
)
add_custom_target(copy_file_test_model DEPENDS test_model.sh)
add_dependencies(wiredtiger_model_test_common copy_file_test_model)
