# Use an existing vcpkg installation or bootstrap one in the source checkout.
# Include this script before the first project() call initializes the toolchain.

if(CMAKE_TOOLCHAIN_FILE)
    # The user has provided their own toolchain. Use as-is.
    message(STATUS "Using toolchain specified by CMAKE_TOOLCHAIN_FILE: "
                   "${CMAKE_TOOLCHAIN_FILE}")
    return()
endif()

# Look for an existing vcpkg installation.
set(_search_paths "$ENV{VCPKG_ROOT}" "${CMAKE_CURRENT_SOURCE_DIR}/.vcpkg")
set(_toolchain_subpath "scripts/buildsystems/vcpkg.cmake")

foreach(_dir IN LISTS _search_paths)
    if(NOT "${_dir}" STREQUAL "" AND EXISTS "${_dir}/${_toolchain_subpath}")
        set(CMAKE_TOOLCHAIN_FILE "${_dir}/${_toolchain_subpath}")
        message(STATUS "Using toolchain from an existing vcpkg installation: "
                       "${CMAKE_TOOLCHAIN_FILE}")
        return()
    endif()
endforeach()

# Fetch the vcpkg registry.
find_package(Git REQUIRED)
include(FetchContent)
set(_vcpkg_release "2026.10.16")

FetchContent_Populate(
    vcpkg
    DOWNLOAD_COMMAND
        "${GIT_EXECUTABLE}" clone --depth 1 --filter=blob:none --branch
        "${_vcpkg_release}" https://github.com/microsoft/vcpkg.git <SOURCE_DIR>
    SOURCE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/.vcpkg")

# Bootstrap vcpkg. This script downloads a pre-built binary if available,
# otherwise builds it from source.
if(CMAKE_HOST_SYSTEM_NAME STREQUAL "Windows")
    set(_vcpkg_bootstrap "${vcpkg_SOURCE_DIR}/bootstrap-vcpkg.bat")
else()
    set(_vcpkg_bootstrap "${vcpkg_SOURCE_DIR}/bootstrap-vcpkg.sh")
endif()

execute_process(COMMAND "${_vcpkg_bootstrap}" -disableMetrics
                        COMMAND_ERROR_IS_FATAL ANY)

set(CMAKE_TOOLCHAIN_FILE "${vcpkg_SOURCE_DIR}/${_toolchain_subpath}")
message(STATUS "Using toolchain from a newly bootstrapped vcpkg installation: "
               "${CMAKE_TOOLCHAIN_FILE}")
