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

# Vcpkg is not installed. First, determine the host platform.
cmake_host_system_information(RESULT _platform QUERY OS_PLATFORM)

if(CMAKE_HOST_SYSTEM_NAME STREQUAL "Darwin")
    set(_vcpkg_download vcpkg-macos)

elseif(CMAKE_HOST_SYSTEM_NAME STREQUAL "Linux")
    if(_platform STREQUAL "aarch64")
        set(_vcpkg_download vcpkg-glibc-arm64)
    elseif(_platform STREQUAL "x86_64")
        set(_vcpkg_download vcpkg-glibc)
    endif()

elseif(CMAKE_HOST_SYSTEM_NAME STREQUAL "Windows")
    if(_platform STREQUAL "AMD64")
        set(_vcpkg_download vcpkg.exe)
    elseif(_platform STREQUAL "ARM64")
        set(_vcpkg_download vcpkg-arm64.exe)
    endif()

endif()

if(NOT _vcpkg_download)
    message(FATAL_ERROR "Unsupported platform")
endif()

# Download vcpkg for the platform.
set(_vcpkg_release "2026-10-29")
string(CONCAT _vcpkg_url
              "https://github.com/microsoft/vcpkg-tool/releases/download/"
              "${_vcpkg_release}/" "${_vcpkg_download}")

include(FetchContent)
FetchContent_Populate(
    vcpkg
    URL "${_vcpkg_url}"
    DOWNLOAD_NO_PROGRESS TRUE
    DOWNLOAD_NO_EXTRACT TRUE)

# Rename binary to what CMake expects.
if(CMAKE_HOST_SYSTEM_NAME STREQUAL "Windows")
    set(_vcpkg "${vcpkg_SOURCE_DIR}/vcpkg.exe")
else()
    set(_vcpkg "${vcpkg_SOURCE_DIR}/vcpkg")
endif()

file(RENAME "${vcpkg_SOURCE_DIR}/${_vcpkg_download}" "${_vcpkg}")

# Make the binary executable.
file(CHMOD "${_vcpkg}" PERMISSIONS OWNER_READ OWNER_WRITE OWNER_EXECUTE)

set(ENV{VCPKG_ROOT} "${vcpkg_SOURCE_DIR}")

# Finally, bootstrap vcpkg.
execute_process(COMMAND "${_vcpkg}" bootstrap-standalone COMMAND_ERROR_IS_FATAL
                        ANY)

set(CMAKE_TOOLCHAIN_FILE "${vcpkg_SOURCE_DIR}/scripts/buildsystems/vcpkg.cmake")
