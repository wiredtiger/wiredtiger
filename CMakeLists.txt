cmake_minimum_required(VERSION 3.21)

option(WT_USE_VCPKG "Use vcpkg to manage dependencies" OFF)
if(WT_USE_VCPKG)
    include(cmake/setup_vcpkg.cmake)
endif()

if(HAVE_UNITTEST)
    list(APPEND VCPKG_MANIFEST_FEATURES unit-tests)
endif()

option(ENABLE_SNAPPY "Build the snappy compressor" ON)
if(ENABLE_SNAPPY)
    list(APPEND VCPKG_MANIFEST_FEATURES snappy)
endif()

option(ENABLE_ZLIB "Build the zlib compressor" ON)
if(ENABLE_ZLIB)
    list(APPEND VCPKG_MANIFEST_FEATURES zlib)
endif()

option(ENABLE_ZSTD "Build the zstd compressor" ON)
if(ENABLE_ZSTD)
    list(APPEND VCPKG_MANIFEST_FEATURES zstd)
endif()

project(WiredTiger C CXX)

# Generate a compile_commands.json file containing the exact compiler calls for
# all translation units of the project in machine-readable form.
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# Import our available build types prior to initializing the
# project.
include(cmake/configs/modes.cmake)
# Import our helpers.
include(cmake/helpers.cmake)
include(cmake/define_libwiredtiger.cmake)
include(cmake/gdb_autoloader_setup.cmake)
# Define installation directory variables
include(GNUInstallDirs)

# Detect the endianness of the target platform.
if(CMAKE_C_BYTE_ORDER STREQUAL "BIG_ENDIAN")
    set(WORDS_BIGENDIAN TRUE)
endif()

# If the user doesn't manually specify the target ARCH and OS, infer them from
# CMAKE_SYSTEM_PROCESSOR / CMAKE_SYSTEM_NAME. This is checked prior to the
# config option being defined (in base.cmake) since it will prevent it having
# a default value.
if(NOT WT_ARCH)
    # PROCESSOR_ARCHITECTURE env variable could be unset on certain Windows systems,
    # in that case map the architecture to x86.
    if("${CMAKE_SYSTEM_PROCESSOR}" MATCHES "^(x86_64|AMD64|)$")
        set(WT_ARCH "x86")
    elseif("${CMAKE_SYSTEM_PROCESSOR}" MATCHES "^(arm64|aarch64)$")
        set(WT_ARCH "aarch64")
    else()
        set(WT_ARCH "${CMAKE_SYSTEM_PROCESSOR}")
    endif()
endif()
if(NOT WT_OS)
    string(TOLOWER "${CMAKE_SYSTEM_NAME}" WT_OS)
endif()

# If the user explicitly passed -DWT_ARCH=... / -DWT_OS=... these
# are already cached and the calls below are no-ops.
set(WT_ARCH "${WT_ARCH}" CACHE STRING "Target architecture for WiredTiger")
set(WT_OS "${WT_OS}" CACHE STRING "Target OS for WiredTiger")

# Architecture and OS specific configuration files.
set(WT_ARCH_FILE "cmake/platform/arch/${WT_ARCH}.cmake")
set(WT_OS_FILE "cmake/platform/os/${WT_OS}.cmake")

if(NOT EXISTS "${CMAKE_CURRENT_LIST_DIR}/${WT_OS_FILE}")
    message(FATAL_ERROR "Unsupported WT_OS '${WT_OS}': ${WT_OS_FILE} does not exist")
endif()

# Try to use CCACHE if available - speeds up build times.
find_program(
    CCACHE ccache
    DOC "Ccache is a compiler cache that speeds up recompilation."
)
if(CCACHE)
    set(CMAKE_C_COMPILER_LAUNCHER ${CCACHE})
    set(CMAKE_CXX_COMPILER_LAUNCHER ${CCACHE})
    message(STATUS "Using ccache: ${CCACHE}")
endif()

# OS specific configuration.
include(${WT_OS_FILE})

# Optional architecture specific configuration.
if(EXISTS "${CMAKE_CURRENT_LIST_DIR}/${WT_ARCH_FILE}")
    include(${WT_ARCH_FILE})
endif()

# Detect third-party libraries and expose imported targets.
# Must run before base.cmake, which derives ENABLE_<lib> defaults from HAVE_LIB<lib>.
include(cmake/third_party/pthread.cmake)
include(cmake/third_party/lz4.cmake)
include(cmake/third_party/sodium.cmake)
include(cmake/third_party/iaa.cmake)

# Load WiredTiger related configuration options.
include(cmake/configs/base.cmake)

# Build-time integrations that depend on base.cmake toggles.
include(cmake/third_party/lazyfs.cmake)
include(cmake/third_party/voidstar.cmake)
include(cmake/third_party/sqlite3.cmake)

if(NOT ENABLE_SHARED AND NOT ENABLE_STATIC)
    message(FATAL_ERROR "Both ENABLE_SHARED & ENABLE_STATIC are disabled. "
        "Need to enable at least one build flavour.")
endif()

# Set the C++ 17 standard.
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(ENABLE_COLORIZE_OUTPUT)
    # Colorize the build error output.
    if(GNU_C_COMPILER OR GNU_CXX_COMPILER)
        add_compile_options(-fdiagnostics-color=always)
    elseif(CLANG_C_COMPILER OR CLANG_CXX_COMPILER)
        add_compile_options(-fcolor-diagnostics)
    endif()
endif()

if(ENABLE_STRICT)
    if(GNU_C_COMPILER)
        include(cmake/strict/gcc_strict.cmake)
    elseif(CLANG_C_COMPILER)
        include(cmake/strict/clang_strict.cmake)
    elseif(MSVC_C_COMPILER)
        include(cmake/strict/cl_strict.cmake)
    endif()
    if(GNU_CXX_COMPILER)
        include(cmake/strict/gxx_strict.cmake)
    elseif(CLANG_CXX_COMPILER)
        include(cmake/strict/clangxx_strict.cmake)
    elseif(MSVC_CXX_COMPILER)
        include(cmake/strict/clxx_strict.cmake)
    endif()
endif()

if(HAVE_UNITTEST)
    find_package(Catch2 CONFIG QUIET)

    if(NOT Catch2_FOUND)
        include(FetchContent)

        FetchContent_Declare(
            Catch2
            GIT_REPOSITORY https://github.com/catchorg/Catch2.git
            GIT_TAG        v2.13.10
            GIT_SHALLOW    TRUE
        )

        FetchContent_MakeAvailable(Catch2)
    endif()
endif()

# Enable CTest. Subsequent targets may additionally define their own ctest definitions.
enable_testing()
include(test/ctest_helpers.cmake)

if(ENABLE_SNAPPY)
    find_package(Snappy CONFIG REQUIRED)
endif()

if(ENABLE_ZLIB)
    find_package(ZLIB CONFIG REQUIRED)
    if(TARGET ZLIB::ZLIBSTATIC)
        set(zlib_target ZLIB::ZLIBSTATIC)
    else()
        set(zlib_target ZLIB::ZLIB)
    endif()
endif()

if(ENABLE_ZSTD)
    find_package(zstd CONFIG REQUIRED)
endif()

# Include the extensions to the build.
add_subdirectory(ext)

# Collect all the library sources we need to compile from the source filelist.
parse_filelist_source(${CMAKE_CURRENT_LIST_DIR}/dist/filelist wt_sources)

if(WT_WIN)
    list(APPEND wt_source ${CMAKE_SOURCE_DIR}/cmake/configs/wiredtiger.def)
    set_source_files_properties(${CMAKE_SOURCE_DIR}/cmake/configs/wiredtiger.def PROPERTIES HEADER_FILE_ONLY TRUE)
endif()

set(builtin_objs)
if(HAVE_BUILTIN_EXTENSION_LZ4)
    list(APPEND builtin_objs $<TARGET_OBJECTS:wiredtiger_lz4>)
endif()

if(ENABLE_SNAPPY AND HAVE_BUILTIN_EXTENSION_SNAPPY)
    list(APPEND builtin_objs $<TARGET_OBJECTS:wiredtiger_snappy>)
endif()

if(HAVE_BUILTIN_EXTENSION_SODIUM)
    list(APPEND builtin_objs $<TARGET_OBJECTS:wiredtiger_sodium>)
endif()

if(ENABLE_ZLIB AND HAVE_BUILTIN_EXTENSION_ZLIB)
    list(APPEND builtin_objs $<TARGET_OBJECTS:wiredtiger_zlib>)
endif()

if(ENABLE_ZSTD AND HAVE_BUILTIN_EXTENSION_ZSTD)
    list(APPEND builtin_objs $<TARGET_OBJECTS:wiredtiger_zstd>)
endif()

if(HAVE_BUILTIN_EXTENSION_IAA)
    list(APPEND builtin_objs $<TARGET_OBJECTS:wiredtiger_iaa>)
endif()

if(HAVE_BUILTIN_EXTENSION_KEY_PROVIDER)
    list(APPEND builtin_objs $<TARGET_OBJECTS:wiredtiger_key_provider>)
endif()

# Generate wiredtiger.h include file.
configure_file(src/include/wiredtiger.h.in "include/wiredtiger.h" @ONLY)
# Generate our wiredtiger_config.h include file.
configure_file(cmake/configs/wiredtiger_config.h.in "config/wiredtiger_config.h" @ONLY)

# If compiling with fPIC, we can create a intermediate library of
# position independent objects, that both the static and shared builds
# can use. This saving on the cost of recompiling the WiredTiger sources
# two times over.
if(WITH_PIC OR ENABLE_SHARED)
    add_library(wt_objs OBJECT ${wt_sources})
    target_include_directories(wt_objs
        PRIVATE
        ${CMAKE_CURRENT_BINARY_DIR}/include
        ${CMAKE_CURRENT_BINARY_DIR}/config
        ${CMAKE_CURRENT_LIST_DIR}/src/include
    )
    # Append any provided C flags.
    if(COMPILER_DIAGNOSTIC_C_FLAGS)
        target_compile_options(wt_objs PRIVATE ${COMPILER_DIAGNOSTIC_C_FLAGS})
    endif()
    if(ENABLE_ANTITHESIS)
        target_include_directories(wt_objs PRIVATE ${CMAKE_SOURCE_DIR}/tools/voidstar/include)
    endif()
    set_property(TARGET wt_objs PROPERTY POSITION_INDEPENDENT_CODE ON)
endif()

if(ENABLE_STATIC)
    if(WITH_PIC)
        define_wiredtiger_library(wiredtiger_static STATIC
            SOURCES $<TARGET_OBJECTS:wt_objs> ${builtin_objs}
            PUBLIC_INCLUDES ${CMAKE_CURRENT_BINARY_DIR}/include
            PRIVATE_INCLUDES ${CMAKE_CURRENT_BINARY_DIR}/config ${CMAKE_CURRENT_LIST_DIR}/src/include
        )
    else()
        define_wiredtiger_library(wiredtiger_static STATIC
            SOURCES ${wt_sources} ${builtin_objs}
            PUBLIC_INCLUDES ${CMAKE_CURRENT_BINARY_DIR}/include
            PRIVATE_INCLUDES ${CMAKE_CURRENT_BINARY_DIR}/config ${CMAKE_CURRENT_LIST_DIR}/src/include
        )
    endif()
endif()

if(ENABLE_SHARED)
    define_wiredtiger_library(wiredtiger_shared SHARED
        SOURCES $<TARGET_OBJECTS:wt_objs> ${builtin_objs}
        PUBLIC_INCLUDES ${CMAKE_CURRENT_BINARY_DIR}/include
        PRIVATE_INCLUDES ${CMAKE_CURRENT_BINARY_DIR}/config ${CMAKE_CURRENT_LIST_DIR}/src/include
    )
    # Set the SOVERSION property of the wiredtiger library, so we can export the appropriately versioned symlinks.
    set_target_properties(wiredtiger_shared PROPERTIES SOVERSION "${VERSION_MAJOR}.${VERSION_MINOR}.${VERSION_PATCH}")

    setup_gdb_autoloader()

    # For MacOS builds we need to generate a dSYM bundle that contains the debug symbols for the
    # WiredTiger library.
    if (WT_DARWIN)
        add_custom_command(
            TARGET wiredtiger_shared POST_BUILD
            COMMAND dsymutil libwiredtiger.${VERSION_MAJOR}.${VERSION_MINOR}.${VERSION_PATCH}.dylib
            COMMENT "Running dsymutil on libwiredtiger.${VERSION_MAJOR}.${VERSION_MINOR}.${VERSION_PATCH}.dylib"
            VERBATIM
        )
    endif()
endif()

# Define an alias target for the WiredTiger library. This being a general target other
# executables can use to link against. Preference the static library build if available
# otherwise fallback to the shared library. We also namespace (::) the target to
# tell CMake that the target name is associated with an ALIAS target, allowing CMake
# to issue a diagnostic message if the target isn't found on subsequent linking commands.
if (ENABLE_STATIC)
    add_library(wt::wiredtiger ALIAS wiredtiger_static)
else()
    add_library(wt::wiredtiger ALIAS wiredtiger_shared)
endif()

# Build the wt utility.
add_subdirectory(src/utilities)

# Establish our install target configuration.
include(cmake/install/install.cmake)

if(ENABLE_PYTHON)
    find_package(Python3 ${PYTHON3_REQUIRED_VERSION}
        COMPONENTS Interpreter Development REQUIRED)

    find_package(SWIG ${SWIG_REQUIRED_VERSION} COMPONENTS python REQUIRED)
    include(UseSWIG)

    add_subdirectory(lang/python)
    add_subdirectory(bench/workgen)
endif()

# Build the wiredtiger test suites.
add_subdirectory(bench/dhandle)
add_subdirectory(bench/wtperf)
add_subdirectory(bench/wt2853_perf)
add_subdirectory(examples)
add_subdirectory(test)

# Build the WiredTiger tools.
add_subdirectory(tools/checksum_bitflip)
if(CMAKE_BUILD_TYPE STREQUAL "TSan")
    add_subdirectory(tools/tsan_playground)
endif()

if(ENABLE_LLVM)
    add_subdirectory(tools/xray_to_optrack)
endif()
