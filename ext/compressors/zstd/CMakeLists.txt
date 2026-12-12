config_bool(
    HAVE_BUILTIN_EXTENSION_ZSTD
    "Builtin zstd compression library."
    DEFAULT OFF
    DEPENDS "ENABLE_ZSTD"
)

if(NOT ENABLE_ZSTD)
    return()
endif()

if(HAVE_BUILTIN_EXTENSION_ZSTD)
    set(link_type "OBJECT")
else()
    set(link_type "MODULE")
endif()

add_library(wiredtiger_zstd ${link_type} zstd_compress.c)
target_include_directories(
    wiredtiger_zstd
    PRIVATE
        ${CMAKE_SOURCE_DIR}/src/include
        ${CMAKE_BINARY_DIR}/include
        ${CMAKE_BINARY_DIR}/config
)
target_link_libraries(wiredtiger_zstd PRIVATE zstd::libzstd)
target_compile_options(
    wiredtiger_zstd
    PRIVATE ${COMPILER_DIAGNOSTIC_C_FLAGS}
)

set_property(TARGET wiredtiger_zstd PROPERTY POSITION_INDEPENDENT_CODE ON)

if(NOT HAVE_BUILTIN_EXTENSION_ZSTD)
    install(TARGETS wiredtiger_zstd
        LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
        ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
    )
endif()
