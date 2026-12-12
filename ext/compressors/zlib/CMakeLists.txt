config_bool(
    HAVE_BUILTIN_EXTENSION_ZLIB
    "Builtin zlib compression library."
    DEFAULT OFF
    DEPENDS "ENABLE_ZLIB"
)

if(NOT ENABLE_ZLIB)
    return()
endif()

if(HAVE_BUILTIN_EXTENSION_ZLIB)
    set(link_type "OBJECT")
else()
    set(link_type "MODULE")
endif()

add_library(wiredtiger_zlib ${link_type} zlib_compress.c)
target_include_directories(
    wiredtiger_zlib
    PRIVATE
        ${CMAKE_SOURCE_DIR}/src/include
        ${CMAKE_BINARY_DIR}/include
        ${CMAKE_BINARY_DIR}/config
)
target_link_libraries(wiredtiger_zlib PRIVATE ${zlib_target})
target_compile_options(
    wiredtiger_zlib
    PRIVATE ${COMPILER_DIAGNOSTIC_C_FLAGS}
)

set_property(TARGET wiredtiger_zlib PROPERTY POSITION_INDEPENDENT_CODE ON)

if(NOT HAVE_BUILTIN_EXTENSION_ZLIB)
    install(TARGETS wiredtiger_zlib
        LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
        ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
    )
endif()
