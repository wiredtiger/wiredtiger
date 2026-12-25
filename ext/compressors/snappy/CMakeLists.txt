config_bool(
    HAVE_BUILTIN_EXTENSION_SNAPPY
    "Builtin snappy compression library."
    DEFAULT OFF
    DEPENDS "ENABLE_SNAPPY"
)

if(NOT ENABLE_SNAPPY)
    return()
endif()

if(HAVE_BUILTIN_EXTENSION_SNAPPY)
    set(link_type "OBJECT")
else()
    set(link_type "MODULE")
endif()

add_library(wiredtiger_snappy ${link_type} snappy_compress.c)
target_include_directories(
    wiredtiger_snappy
    PRIVATE
        ${CMAKE_SOURCE_DIR}/src/include
        ${CMAKE_BINARY_DIR}/include
        ${CMAKE_BINARY_DIR}/config
)
target_link_libraries(wiredtiger_snappy PRIVATE Snappy::snappy)
target_compile_options(
    wiredtiger_snappy
    PRIVATE ${COMPILER_DIAGNOSTIC_C_FLAGS}
)

set_property(TARGET wiredtiger_snappy PROPERTY POSITION_INDEPENDENT_CODE ON)

if(NOT HAVE_BUILTIN_EXTENSION_SNAPPY)
    install(TARGETS wiredtiger_snappy
        LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
        ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
    )
endif()
