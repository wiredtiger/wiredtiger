define_c_test(
    TARGET test_wt10461_skip_list_stress
    SOURCES wt10461_skip_list_stress/main.c
    DIR_NAME wt10461_skip_list_stress
    EXEC_SCRIPT ${CMAKE_CURRENT_SOURCE_DIR}/wt10461_skip_list_stress/smoke.sh
    ARGUMENTS $<TARGET_FILE:test_wt10461_skip_list_stress>
    DEPENDS "WT_POSIX"
    LABEL "long_running"
)

define_c_test(
    TARGET test_normalized_pos
    SOURCES normalized_pos/main.c
    DIR_NAME normalized_pos
    EXEC_SCRIPT ${CMAKE_CURRENT_SOURCE_DIR}/normalized_pos/smoke.sh
    ARGUMENTS $<TARGET_FILE:test_normalized_pos>
    DEPENDS "WT_POSIX"
)

# The cache read trim test measures live heap bytes through the C library's malloc information.
include(CheckSymbolExists)
check_symbol_exists(mallinfo "malloc.h" WT_HAVE_MALLINFO)
check_symbol_exists(mallinfo2 "malloc.h" WT_HAVE_MALLINFO2)

define_c_test(
    TARGET test_cache_read_trim
    SOURCES cache_read_trim/main.c
    DIR_NAME cache_read_trim
    # The malloc information call returns a structure.
    FLAGS "$<$<C_COMPILER_ID:GNU>:-Wno-aggregate-return>" "$<$<BOOL:${WT_HAVE_MALLINFO2}>:-DHAVE_MALLINFO2>"
    ARGUMENTS -h $<SHELL_PATH:$<TARGET_FILE_DIR:test_cache_read_trim>/WT_HOME> -n 6000000
    DEPENDS "WT_HAVE_MALLINFO"
)

define_c_test(
    TARGET test_config
    SOURCES config/main.c
    DIR_NAME config
    ARGUMENTS -h $<SHELL_PATH:$<TARGET_FILE_DIR:test_config>/WT_HOME>
    DEPENDS "WT_POSIX"
)

define_c_test(
    TARGET test_incr_backup
    SOURCES incr_backup/main.c
    DIR_NAME incr_backup
    EXEC_SCRIPT ${CMAKE_CURRENT_SOURCE_DIR}/incr_backup/smoke.sh
    ARGUMENTS $<TARGET_FILE:test_incr_backup>
    DEPENDS "WT_POSIX"
)

define_c_test(
    TARGET test_random
    SOURCES random/main.c
    DIR_NAME random
    DEPENDS "WT_POSIX"
    # This test takes over 20 minutes under ASan testing
    LABEL "long_running"
)

define_c_test(
    TARGET test_random_abort
    SOURCES random_abort/main.c
    DIR_NAME random_abort
    EXEC_SCRIPT ${CMAKE_CURRENT_SOURCE_DIR}/random_abort/smoke.sh
    ARGUMENTS $<TARGET_FILE:test_random_abort>
    ADDITIONAL_FILES ${CMAKE_CURRENT_SOURCE_DIR}/random_abort/smoke_lazyfs.sh
    DEPENDS "WT_POSIX"
)

define_c_test(
    TARGET test_random_directio
    SOURCES
        random_directio/main.c
        random_directio/util.c
    DIR_NAME random_directio
    EXEC_SCRIPT ${CMAKE_CURRENT_SOURCE_DIR}/random_directio/smoke.sh
    ARGUMENTS $<TARGET_FILE:test_random_directio>
    DEPENDS "WT_POSIX"
)

define_c_test(
    TARGET test_random_session
    SOURCES random_session/main.c
    DIR_NAME random_session
    ARGUMENTS
    DEPENDS "WT_POSIX"
)

define_c_test(
    TARGET test_rwlock
    SOURCES rwlock/main.c
    DIR_NAME rwlock
    ARGUMENTS -h $<SHELL_PATH:$<TARGET_FILE_DIR:test_rwlock>/WT_HOME>
    DEPENDS "WT_POSIX"
    ADDITIONAL_FILES
        ${CMAKE_CURRENT_SOURCE_DIR}/time_shift_test.sh
)

define_c_test(
    TARGET test_schema_abort
    SOURCES schema_abort/main.c
    DIR_NAME schema_abort
    EXEC_SCRIPT ${CMAKE_CURRENT_SOURCE_DIR}/schema_abort/smoke.sh
    ARGUMENTS $<TARGET_FILE:test_schema_abort>
    ADDITIONAL_FILES ${CMAKE_CURRENT_SOURCE_DIR}/schema_abort/smoke_lazyfs.sh
    DEPENDS "WT_POSIX"
)

if(ENABLE_PALITE AND WT_POSIX)
    create_test_executable(test_schema_disagg_abort
        SOURCES
            schema_disagg_abort/ckpt.c
            schema_disagg_abort/event_pipe.c
            schema_disagg_abort/evq.c
            schema_disagg_abort/generator.c
            schema_disagg_abort/main.c
            schema_disagg_abort/node.c
            schema_disagg_abort/parent.c
            schema_disagg_abort/reader.c
            schema_disagg_abort/schema_disagg_abort.h
            schema_disagg_abort/subproc.c
            schema_disagg_abort/subproc.h
            schema_disagg_abort/verify.c
            schema_disagg_abort/worker.c
        ADDITIONAL_FILES ${CMAKE_CURRENT_SOURCE_DIR}/schema_disagg_abort/smoke.sh
        BINARY_DIR ${CMAKE_CURRENT_BINARY_DIR}/schema_disagg_abort
    )
    # Use C++ linker for building this target.
    # When building sanitized builds (ASan, UBSan, etc) the C++ linker is required
    # to link against the C++ sanitizer runtimes.
    # Some extensions (PALite) require C++ runtime to be linked
    # for sanitizers to work correctly.
    if(TARGET test_schema_disagg_abort)
        set_target_properties(test_schema_disagg_abort PROPERTIES LINKER_LANGUAGE CXX)
    endif()
endif()

define_c_test(
    TARGET test_scope
    SOURCES scope/main.c
    DIR_NAME scope
    ARGUMENTS -h $<SHELL_PATH:$<TARGET_FILE_DIR:test_scope>/WT_HOME>
)

define_c_test(
    TARGET test_timestamp_abort
    SOURCES timestamp_abort/main.c
    DIR_NAME timestamp_abort
    EXEC_SCRIPT ${CMAKE_CURRENT_SOURCE_DIR}/timestamp_abort/smoke.sh
    ARGUMENTS -b $<TARGET_FILE:test_timestamp_abort>
    ADDITIONAL_FILES ${CMAKE_CURRENT_SOURCE_DIR}/timestamp_abort/smoke_lazyfs.sh
    DEPENDS "WT_POSIX"
    LABEL "long_running"
)

define_c_test(
    TARGET test_timestamp_abort_stress
    SOURCES timestamp_abort/main.c
    DIR_NAME timestamp_abort
    EXEC_SCRIPT ${CMAKE_CURRENT_SOURCE_DIR}/timestamp_abort/smoke.sh
    ARGUMENTS -s -b $<TARGET_FILE:test_timestamp_abort>_stress
    DEPENDS "WT_POSIX"
    LABEL "long_running"
)

define_c_test(
    TARGET test_truncated_log
    SOURCES truncated_log/main.c
    DIR_NAME truncated_log
    EXEC_SCRIPT ${CMAKE_CURRENT_SOURCE_DIR}/truncated_log/smoke.sh
    ARGUMENTS $<TARGET_FILE:test_truncated_log>
    DEPENDS "WT_POSIX"
)

define_c_test(
    TARGET test_wt1965_col_efficiency
    SOURCES wt1965_col_efficiency/main.c
    DIR_NAME wt1965_col_efficiency
    ARGUMENTS -h $<SHELL_PATH:$<TARGET_FILE_DIR:test_wt1965_col_efficiency>/WT_HOME>
    DEPENDS "WT_POSIX"
)

define_c_test(
    TARGET test_wt2246_col_append
    SOURCES wt2246_col_append/main.c
    DIR_NAME wt2246_col_append
    ARGUMENTS -h $<SHELL_PATH:$<TARGET_FILE_DIR:test_wt2246_col_append>/WT_HOME>
    # This test takes over 15 minutes under TSan testing
    LABEL "long_running"
)

define_c_test(
    TARGET test_wt2535_insert_race
    SOURCES wt2535_insert_race/main.c
    DIR_NAME wt2535_insert_race
    EXEC_SCRIPT ${CMAKE_CURRENT_SOURCE_DIR}/wt2535_insert_race/smoke.sh
    ARGUMENTS $<TARGET_FILE:test_wt2535_insert_race>
    DEPENDS "WT_POSIX"
    # This test takes over 15 minutes under TSan testing
    LABEL "long_running"
)

define_c_test(
    TARGET test_wt2695_checksum
    SOURCES wt2695_checksum/main.c
    DIR_NAME wt2695_checksum
    ARGUMENTS -h $<SHELL_PATH:$<TARGET_FILE_DIR:test_wt2695_checksum>/WT_HOME>
)

define_c_test(
    TARGET test_wt2719_reconfig
    SOURCES wt2719_reconfig/main.c
    DIR_NAME wt2719_reconfig
    ARGUMENTS -h $<SHELL_PATH:$<TARGET_FILE_DIR:test_wt2719_reconfig>/WT_HOME>
    DEPENDS "WT_POSIX"
)

define_c_test(
    TARGET test_wt2909_checkpoint_integrity
    SOURCES wt2909_checkpoint_integrity/main.c
    DIR_NAME wt2909_checkpoint_integrity
    # We need to manually specify the location of the fail fs library
    # and build directory as the build path is more dynamic.
    FLAGS "-DWT_FAIL_FS_LIB=\"ext/test/fail_fs/libwiredtiger_fail_fs.so\""
    EXEC_SCRIPT ${CMAKE_CURRENT_SOURCE_DIR}/wt2909_checkpoint_integrity/smoke.sh
    ARGUMENTS -b ${CMAKE_BINARY_DIR} $<TARGET_FILE:test_wt2909_checkpoint_integrity>
    DEPENDS "WT_POSIX"
    LABEL "long_running"
)

define_c_test(
    TARGET test_wt3120_filesys
    SOURCES wt3120_filesys/main.c
    DIR_NAME wt3120_filesys
    # We need to manually specify the location of the fail fs library
    # and build directory as the build path is more dynamic.
    FLAGS "-DWT_FAIL_FS_LIB=\"ext/test/fail_fs/libwiredtiger_fail_fs.so\""
    ARGUMENTS -b ${CMAKE_BINARY_DIR} -h $<SHELL_PATH:$<TARGET_FILE_DIR:test_wt3120_filesys>/WT_HOME>
    DEPENDS "WT_POSIX"
)

define_c_test(
    TARGET test_wt3184_dup_index_collator
    SOURCES wt3184_dup_index_collator/main.c
    DIR_NAME wt3184_dup_index_collator
    ARGUMENTS -h $<SHELL_PATH:$<TARGET_FILE_DIR:test_wt3184_dup_index_collator>/WT_HOME>
)

define_c_test(
    TARGET test_wt3338_partial_update
    SOURCES wt3338_partial_update/main.c
    DIR_NAME wt3338_partial_update
    ARGUMENTS -h $<SHELL_PATH:$<TARGET_FILE_DIR:test_wt3338_partial_update>/WT_HOME>
    DEPENDS "WT_POSIX"
    # This test takes over an hour under ASan testing
    LABEL "long_running"
)

define_c_test(
    TARGET test_wt3363_checkpoint_op_races
    SOURCES wt3363_checkpoint_op_races/main.c
    DIR_NAME wt3363_checkpoint_op_races
    ARGUMENTS -h $<SHELL_PATH:$<TARGET_FILE_DIR:test_wt3363_checkpoint_op_races>/WT_HOME>
    DEPENDS "WT_POSIX"
)

define_c_test(
    TARGET test_wt3874_pad_byte_collator
    SOURCES wt3874_pad_byte_collator/main.c
    DIR_NAME wt3874_pad_byte_collator
    ARGUMENTS -h $<SHELL_PATH:$<TARGET_FILE_DIR:test_wt3874_pad_byte_collator>/WT_HOME>
)

define_c_test(
    TARGET test_wt4105_large_doc_small_upd
    SOURCES wt4105_large_doc_small_upd/main.c
    DIR_NAME wt4105_large_doc_small_upd
    EXEC_SCRIPT ${CMAKE_CURRENT_SOURCE_DIR}/wt4105_large_doc_small_upd/smoke.sh
    ARGUMENTS $<TARGET_FILE:test_wt4105_large_doc_small_upd>
    DEPENDS "WT_POSIX"
)

define_c_test(
    TARGET test_wt4117_checksum
    SOURCES wt4117_checksum/main.c
    DIR_NAME wt4117_checksum
    ARGUMENTS -h $<SHELL_PATH:$<TARGET_FILE_DIR:test_wt4117_checksum>/WT_HOME>
)

define_c_test(
    TARGET test_wt4156_metadata_salvage
    SOURCES wt4156_metadata_salvage/main.c
    DIR_NAME wt4156_metadata_salvage
    ARGUMENTS -h $<SHELL_PATH:$<TARGET_FILE_DIR:test_wt4156_metadata_salvage>/WT_HOME>
    DEPENDS "WT_POSIX"
)

define_c_test(
    TARGET test_wt4333_handle_locks
    SOURCES wt4333_handle_locks/main.c
    DIR_NAME wt4333_handle_locks
    ARGUMENTS -h $<SHELL_PATH:$<TARGET_FILE_DIR:test_wt4333_handle_locks>/WT_HOME>
    DEPENDS "WT_POSIX"
    LABEL "long_running"
)

define_c_test(
    TARGET test_wt4891_meta_ckptlist_get_alloc
    SOURCES wt4891_meta_ckptlist_get_alloc/main.c
    DIR_NAME wt4891_meta_ckptlist_get_alloc
    ARGUMENTS -h $<SHELL_PATH:$<TARGET_FILE_DIR:test_wt4891_meta_ckptlist_get_alloc>/WT_HOME>
)

define_c_test(
    TARGET test_wt6185_modify_ts
    SOURCES wt6185_modify_ts/main.c
    DIR_NAME wt6185_modify_ts
    EXEC_SCRIPT ${CMAKE_CURRENT_SOURCE_DIR}/wt6185_modify_ts/smoke.sh
    ARGUMENTS $<TARGET_FILE:test_wt6185_modify_ts>
    DEPENDS "WT_POSIX"
)

define_c_test(
    TARGET test_wt6616_checkpoint_oldest_ts
    SOURCES wt6616_checkpoint_oldest_ts/main.c
    DIR_NAME wt6616_checkpoint_oldest_ts
    EXEC_SCRIPT ${CMAKE_CURRENT_SOURCE_DIR}/wt6616_checkpoint_oldest_ts/smoke.sh
    ARGUMENTS $<TARGET_FILE:test_wt6616_checkpoint_oldest_ts>
    DEPENDS "WT_POSIX"
)

define_c_test(
    TARGET test_wt7989_compact_checkpoint
    SOURCES wt7989_compact_checkpoint/main.c
    DIR_NAME wt7989_compact_checkpoint
    ARGUMENTS -h $<SHELL_PATH:$<TARGET_FILE_DIR:test_wt7989_compact_checkpoint>/WT_HOME>
    DEPENDS "WT_POSIX"
    # This test takes over 40 minutes under ASan testing
    LABEL "long_running"
)

define_c_test(
    TARGET test_wt9199_checkpoint_txn_commit_race
    SOURCES wt9199_checkpoint_txn_commit_race/main.c
    DIR_NAME wt9199_checkpoint_txn_commit_race
    ARGUMENTS -h $<SHELL_PATH:$<TARGET_FILE_DIR:test_wt9199_checkpoint_txn_commit_race>/WT_HOME>
    DEPENDS "WT_POSIX"
    LABEL "long_running"
)

define_c_test(
    TARGET test_wt8057_compact_stress
    SOURCES wt8057_compact_stress/main.c
    DIR_NAME wt8057_compact_stress
    ARGUMENTS -h $<SHELL_PATH:$<TARGET_FILE_DIR:test_wt8057_compact_stress>/WT_HOME>
    DEPENDS "WT_POSIX"
)

define_c_test(
    TARGET test_wt8246_compact_rts_data_correctness
    SOURCES wt8246_compact_rts_data_correctness/main.c
    DIR_NAME wt8246_compact_rts_data_correctness
    ARGUMENTS -h $<SHELL_PATH:$<TARGET_FILE_DIR:test_wt8246_compact_rts_data_correctness>/WT_HOME>
    DEPENDS "WT_POSIX"
    LABEL "long_running"
)

define_c_test(
    TARGET test_wt8963_insert_stress
    SOURCES wt8963_insert_stress/main.c
    DIR_NAME wt8963_insert_stress
    ARGUMENTS -h $<SHELL_PATH:$<TARGET_FILE_DIR:test_wt8963_insert_stress>/WT_HOME>
    DEPENDS "WT_POSIX"
    # This test takes over an hour under ASan testing
    LABEL "long_running"
)

define_c_test(
    TARGET test_wt9937_parse_opts
    SOURCES wt9937_parse_opts/main.c
    DIR_NAME wt9937_parse_opts
    ARGUMENTS
    DEPENDS "WT_POSIX"
)

define_c_test(
    TARGET test_wt10897_compact_quick_interrupt
    SOURCES wt10897_compact_quick_interrupt/main.c
    DIR_NAME wt10897_compact_quick_interrupt
    ARGUMENTS
    DEPENDS "WT_POSIX"
)

define_c_test(
    TARGET test_wt11126_compile_config
    SOURCES wt11126_compile_config/main.c
    DIR_NAME wt11126_compile_config
    ARGUMENTS
    DEPENDS "WT_POSIX"
)

define_c_test(
    TARGET test_wt11440_config_check
    SOURCES wt11440_config_check/main.c
    DIR_NAME wt11440_config_check
    ARGUMENTS
    DEPENDS "WT_POSIX"
)

define_c_test(
    TARGET test_wt12015_backup_corruption
    SOURCES wt12015_backup_corruption/main.c
    DIR_NAME wt12015_backup_corruption
    ARGUMENTS
    DEPENDS "WT_POSIX"
    # This test takes over 15 minutes under TSan testing
    LABEL "long_running"
)

define_c_test(
    TARGET test_wt13867_interrupt_eviction_handler
    SOURCES wt13867_interrupt_eviction_handler/main.c
    DIR_NAME wt13867_interrupt_eviction_handler
    ARGUMENTS
    DEPENDS "WT_POSIX"
)

define_c_test(
    TARGET test_wt19266_page_wait_rollback
    SOURCES wt19266_page_wait_rollback/main.c
    DIR_NAME wt19266_page_wait_rollback
    ARGUMENTS
    DEPENDS "WT_POSIX"
)

define_c_test(
    TARGET test_wt15907_conn_stat_race
    SOURCES wt15907_conn_stat_race/main.c
    DIR_NAME wt15907_conn_stat_race
    ARGUMENTS
    DEPENDS "WT_POSIX"
)

define_c_test(
    TARGET test_wt16990_disagg_checkpoint_panic
    SOURCES wt16990_disagg_checkpoint_panic/main.c
    DIR_NAME wt16990_disagg_checkpoint_panic
    ARGUMENTS -b ${CMAKE_BINARY_DIR} -G
    DEPENDS "WT_POSIX"
    LABEL "disagg"
)

define_c_test(
    TARGET test_wt17911_prepared_deep_chain
    SOURCES wt17911_prepared_deep_chain/main.c
    DIR_NAME wt17911_prepared_deep_chain
    ARGUMENTS -h $<SHELL_PATH:$<TARGET_FILE_DIR:test_wt17911_prepared_deep_chain>/WT_HOME>
    DEPENDS "WT_POSIX"
)

# Use C++ linker for building this target.
# When building sanitized builds (ASan, UBSan, etc) the C++ linker is required
# to link against the C++ sanitizer runtimes.
# Some extensions (PALite) require C++ runtime to be linked
# for sanitizers to work correctly.
if(TARGET test_wt16990_disagg_checkpoint_panic)
    set_target_properties(test_wt16990_disagg_checkpoint_panic PROPERTIES LINKER_LANGUAGE CXX)
endif()

define_c_test(
    TARGET test_wt17597_backup_force_stop_race
    SOURCES wt17597_backup_force_stop_race/main.c
    DIR_NAME wt17597_backup_force_stop_race
    ARGUMENTS
    DEPENDS "WT_POSIX"
)

define_c_test(
    TARGET test_wt18959_log_scan_truncate
    SOURCES wt18959_log_scan_truncate/main.c
    DIR_NAME wt18959_log_scan_truncate
    EXEC_SCRIPT ${CMAKE_CURRENT_SOURCE_DIR}/wt18959_log_scan_truncate/smoke.sh
    ARGUMENTS $<TARGET_FILE:test_wt18959_log_scan_truncate>
    DEPENDS "WT_POSIX"
)

define_c_test(
    TARGET test_wt18969_log_backup_seal
    SOURCES wt18969_log_backup_seal/main.c
    DIR_NAME wt18969_log_backup_seal
    EXEC_SCRIPT ${CMAKE_CURRENT_SOURCE_DIR}/wt18969_log_backup_seal/smoke.sh
    ARGUMENTS $<TARGET_FILE:test_wt18969_log_backup_seal>
    DEPENDS "WT_POSIX"
)

define_c_test(
    TARGET test_wt19101_readonly_lock_open
    SOURCES wt19101_readonly_lock_open/main.c
    DIR_NAME wt19101_readonly_lock_open
    # We need to manually specify the location of the fail fs library
    # and build directory as the build path is more dynamic.
    FLAGS "-DWT_FAIL_FS_LIB=\"ext/test/fail_fs/libwiredtiger_fail_fs.so\""
    ARGUMENTS -b ${CMAKE_BINARY_DIR} -h $<SHELL_PATH:$<TARGET_FILE_DIR:test_wt19101_readonly_lock_open>/WT_HOME>
    DEPENDS "WT_POSIX"
)

define_c_test(
    TARGET test_wt19120_backup_newfile_race
    SOURCES wt19120_backup_newfile_race/main.c
    DIR_NAME wt19120_backup_newfile_race
    ARGUMENTS
    DEPENDS "WT_POSIX"
)
