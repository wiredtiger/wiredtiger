# Use an existing vcpkg installation or bootstrap one in the build directory.
# Include this script before the first project() call initializes the toolchain.

if(CMAKE_TOOLCHAIN_FILE)
    # The user has provided their own toolchain. Use as-is.
    return()
endif()

# Look for an existing vcpkg installation.
if(NOT "$ENV{VCPKG_ROOT}" STREQUAL "")
    set(_vcpkg_root "$ENV{VCPKG_ROOT}")
elseif(EXISTS "${CMAKE_CURRENT_BINARY_DIR}/vcpkg-src")
    set(_vcpkg_root "${CMAKE_CURRENT_BINARY_DIR}/vcpkg-src")
endif()

if(_vcpkg_root)
    set(CMAKE_TOOLCHAIN_FILE "${_vcpkg_root}/scripts/buildsystems/vcpkg.cmake")
    return()
endif()

# Fetch the vcpkg registry.
include(FetchContent)
set(_vcpkg_release "2026.10.16")
FetchContent_Populate(
    vcpkg
    GIT_REPOSITORY https://github.com/microsoft/vcpkg.git
    GIT_TAG "${_vcpkg_release}")

# Bootstrap vcpkg. This script downloads a pre-built binary if available,
# otherwise builds it from source.
if(CMAKE_HOST_SYSTEM_NAME STREQUAL "Windows")
    set(_vcpkg_bootstrap "${vcpkg_SOURCE_DIR}/bootstrap-vcpkg.bat")
else()
    set(_vcpkg_bootstrap "${vcpkg_SOURCE_DIR}/bootstrap-vcpkg.sh")
endif()

execute_process(COMMAND "${_vcpkg_bootstrap}" COMMAND_ERROR_IS_FATAL ANY)
set(CMAKE_TOOLCHAIN_FILE "${vcpkg_SOURCE_DIR}/scripts/buildsystems/vcpkg.cmake")
