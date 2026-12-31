# Assertion unit tests require overriding wt_abort such that WiredTiger no longer crashes.
# This change will break assertions for all other testing so these tests must be run on their own.
if(HAVE_UNITTEST_ASSERTS)
    if(HAVE_DIAGNOSTIC AND WT_POSIX)
        set(unittests misc_tests/test_single_thread_check.cpp)
    elseif(NOT HAVE_DIAGNOSTIC)
        # This test enables and disables asserts at runtime.
        # This cannot be done if HAVE_DIAGNOSTIC forces them on at compile time.
        set(unittests misc_tests/test_assertions.cpp)
    endif()
else()
    # Generic tests: no platform or feature requirements.
    set(unittests
        misc_tests/test_acquire_release_macros.cpp
        misc_tests/test_cell_fast_truncate_unpack.cpp
        misc_tests/test_cell_prepared_time_window.cpp
        misc_tests/test_checkpoint_log_cleanup.cpp
        misc_tests/test_checkpoint_session_flag.cpp
        misc_tests/test_checkpoint_skip.cpp
        misc_tests/test_checkpoint_time.cpp
        misc_tests/test_ckpt_eviction_snapshot.cpp
        misc_tests/test_ckpt_snapshot_size.cpp
        misc_tests/test_cond_signal_n.cpp
        misc_tests/test_config.cpp
        misc_tests/test_conn_api_name.cpp
        misc_tests/test_conn_stat_open_cursor_count.cpp
        misc_tests/test_crc32.cpp
        misc_tests/test_dhandle_close_action.cpp
        misc_tests/test_dhandle_ebusy.cpp
        misc_tests/test_dhandle_hs_lookup.cpp
        misc_tests/test_disagg_block_header_size.cpp
        misc_tests/test_disagg_block_header_version.cpp
        misc_tests/test_disagg_block_read_checksum.cpp
        misc_tests/test_disagg_meta_config.cpp
        misc_tests/test_disagg_replace_checkpoint.cpp
        misc_tests/test_disagg_stable_config.cpp
        misc_tests/test_error.cpp
        misc_tests/test_evict_app_assist_interrupt.cpp
        misc_tests/test_evict_bool_options_reconfigure.cpp
        misc_tests/test_evict_bounded_wait.cpp
        misc_tests/test_evict_clear_walks.cpp
        misc_tests/test_evict_disagg_cache_eligible.cpp
        misc_tests/test_evict_disagg_cache_source.cpp
        misc_tests/test_evict_needed_pct_full.cpp
        misc_tests/test_evict_read_gen.cpp
        misc_tests/test_evict_walk_budget.cpp
        misc_tests/test_evict_updates_trigger_reconfigure.cpp
        misc_tests/test_file_id.cpp
        misc_tests/test_futex.cpp
        misc_tests/test_internal_access.cpp
        misc_tests/test_intpack.cpp
        misc_tests/test_mock_session.cpp
        misc_tests/test_modify_tombstone_namespace.cpp
        misc_tests/test_page_delta_merge_empty_value.cpp
        misc_tests/test_page_delta_merge_state_cleanup.cpp
        misc_tests/test_page_log_handle.cpp
        misc_tests/test_pow.cpp
        misc_tests/test_prepare_mod_sort.cpp
        misc_tests/test_rec_upd_select.cpp
        misc_tests/test_ref_addr_discard.cpp
        misc_tests/test_reconciliation_tracking.cpp
        misc_tests/test_ref_page_type.cpp
        misc_tests/test_rwlock_api.cpp
        misc_tests/test_rwlock_writer_waiting.cpp
        misc_tests/test_layered_ingest_uri.cpp
        misc_tests/test_layered_table_map.cpp
        misc_tests/test_semaphore.cpp
        misc_tests/test_session_config.cpp
        misc_tests/test_string_match.cpp
        misc_tests/test_tailq.cpp
        misc_tests/test_timestamp_validation.cpp
        misc_tests/test_txn_config.cpp
        misc_tests/test_txn_pinned_timestamp_stat.cpp
        misc_tests/test_verify_compare_page_id_lists.cpp
        misc_tests/test_verify_progress.cpp
        block/api/test_block_api_misc.cpp
        block/api/test_block_api_write.cpp
        block/unit/test_bitstring.cpp
        block/unit/test_block_addr.cpp
        block/unit/test_block_bitflip.cpp
        block/unit/test_block_ckpt.cpp
        block/unit/test_block_file.cpp
        block/unit/test_block_other.cpp
        block/unit/test_block_session_bms.cpp
        block/unit/test_block_session_ext.cpp
        block/unit/test_block_session_size.cpp
        block/unit/test_extent_list.cpp
        block/unit/test_extent_list_front_extent.cpp
        block/unit/test_extent_list_insert_wo_block.cpp
        block/unit/test_extent_list_search.cpp
        block/unit/test_extent_list_insert_block.cpp
        block/unit/test_extent_list_merge_last.cpp
        btree/unit/test_btcur_seek.cpp
        btree/unit/test_btree_cache_resident.cpp
        btree/unit/test_btree_eviction_enabled.cpp
        btree/unit/test_btree_read_trim_image.cpp
        cross_checkpoint_caching/unit/test_cross_checkpoint_caching_get.cpp
        cross_checkpoint_caching/unit/test_cross_checkpoint_caching_put.cpp
        cross_checkpoint_caching/unit/test_cross_checkpoint_caching_release.cpp
        cursors/api/test_bulk_cursor.cpp
        cursors/unit/test_bounds_restore.cpp
        cursors/unit/test_cursor_get_raw_key_value.cpp
        cursors/unit/test_cursor_next_raw_key_value_batch.cpp
        cursors/unit/test_cursor_next_raw_key_value_batch_errors.cpp
        cursors/unit/test_cursor_next_raw_key_value_batch_modify.cpp
        cursors/unit/test_curstat_size.cpp
        cursors/unit/test_layered_op.cpp
        cursors/unit/test_session_prefetch_check.cpp
        ext/test_key_provider.cpp
        ext/test_key_provider_header.cpp
        ext/test_checkpoint_meta_version.cpp
        ext/test_compressor_stored_length.cpp
        ext/test_load_extension.cpp
        sub_level_error/api/test_sub_level_error_session_get_last_error.cpp
        sub_level_error/api/test_sub_level_error_strerror.cpp
        sub_level_error/unit/test_sub_level_error_api_end.cpp
        sub_level_error/unit/test_sub_level_error_nested_api_calls.cpp
        sub_level_error/unit/test_sub_level_error_compact.cpp
        sub_level_error/unit/test_sub_level_error_drop_conflict.cpp
        sub_level_error/unit/test_sub_level_error_drop_uncommitted_dirty.cpp
        sub_level_error/unit/test_sub_level_error_is_valid_sub_level_error.cpp
        sub_level_error/unit/test_sub_level_error_msg_macros.cpp
        sub_level_error/unit/test_sub_level_error_rollback.cpp
        sub_level_error/unit/test_sub_level_error_session_set_last_error.cpp
        truncate/test_truncate_visible_check.cpp
        truncate/test_layered_truncate_visibility.cpp
        truncate/test_layered_table_truncate_clear.cpp
        truncate/test_layered_table_truncate_gc.cpp
        truncate/test_layered_table_truncate_rollback.cpp
    )
endif()

# FIXME-WT-14051: Live restore is not supported on Windows
if(WT_POSIX)
    set(live_restore_sources
        live_restore/live_restore_test_env.cpp
        live_restore/utils_live_restore.cpp
        live_restore/api/test_live_restore_fh_lock_close_sync.cpp
        live_restore/api/test_live_restore_fh_read_write.cpp
        live_restore/api/test_live_restore_fh_size.cpp
        live_restore/api/test_live_restore_fh_truncate.cpp
        live_restore/api/test_live_restore_fs_directory_list.cpp
        live_restore/api/test_live_restore_fs_exist.cpp
        live_restore/api/test_live_restore_fs_open_file.cpp
        live_restore/api/test_live_restore_fs_remove_rename.cpp
        live_restore/api/test_live_restore_fs_size.cpp
        live_restore/unit/test_live_restore_bitmap_encode_decode.cpp
        live_restore/unit/test_live_restore_bitmap_filling_bit_range.cpp
        live_restore/unit/test_live_restore_compute_read_end_bit.cpp
        live_restore/unit/test_live_restore_fill_hole.cpp
        sub_level_error/unit/test_sub_level_error_live_restore_conflict.cpp
    )
endif()

if(TARGET wiredtiger_palite)
    set(palite_test_sources
        misc_tests/layered_disagg_utils.cpp
        misc_tests/test_layered_ingest_lazy_open.cpp
        misc_tests/test_layered_ingest_prune_walk.cpp
        misc_tests/test_layered_prepare_stepdown.cpp
        misc_tests/test_layered_snapshot_pickup.cpp
        misc_tests/test_layered_snapshot_stress.cpp
        misc_tests/test_palite_victim_cache.cpp
        misc_tests/test_sweep_outdated_in_use.cpp
        truncate/test_insert_truncate_entry.cpp
        truncate/test_follower_truncate_commit_rollback_gc.cpp
        truncate/test_truncate_write_conflict.cpp
    )
endif()

# These tests require WiredTiger to abort - HAVE_UNITTEST_ASSERTS prevents this.
if(TARGET wiredtiger_palite AND NOT HAVE_UNITTEST_ASSERTS)
    list(APPEND palite_test_sources misc_tests/test_layered_missing_stable.cpp)
endif()

set(unittest_sources
    main.cpp
    utils.cpp
    block/util_block.cpp
    block/utils_extlist.cpp
    cross_checkpoint_caching/cross_checkpoint_caching_test_env.cpp
    sub_level_error/utils_sub_level_error.cpp
    wrappers/block_mods.cpp
    wrappers/config_parser.cpp
    wrappers/connection_wrapper.cpp
    wrappers/item_wrapper.cpp
    wrappers/mock_connection.cpp
    wrappers/mock_metadata_cursor.cpp
    wrappers/mock_session.cpp
    truncate/truncate_list_helpers.cpp
    ${unittests}
    ${live_restore_sources}
    ${palite_test_sources}
)

create_test_executable(catch2-unittests
    SOURCES
        ${unittest_sources}
    INCLUDES
        ${CMAKE_CURRENT_SOURCE_DIR}
        ${CMAKE_SOURCE_DIR}
    FLAGS
        ${COMPILER_DIAGNOSTIC_CXX_FLAGS}
    LIBS
        Catch2::Catch2
    CXX
)

# FIXME-WT-18597: Catch2 v2 uses std::nothrow without including <new>.
target_compile_options(catch2-unittests
    PRIVATE $<IF:$<BOOL:${MSVC_CXX_COMPILER}>,/FInew,-include new>
)

if(NOT HAVE_BUILTIN_EXTENSION_KEY_PROVIDER)
    target_compile_definitions(catch2-unittests
        PRIVATE
            KEY_PROVIDER_EXTENSION="$<TARGET_FILE:wiredtiger_key_provider>"
    )
    if(NOT HAVE_UNITTEST_ASSERTS)
        add_dependencies(catch2-unittests wiredtiger_key_provider)
    endif()
endif()

if(palite_test_sources)
    target_compile_definitions(catch2-unittests
        PRIVATE PALITE_EXTENSION="$<TARGET_FILE:wiredtiger_palite>"
    )
    add_dependencies(catch2-unittests wiredtiger_palite)
endif()

# The compressor tests load whichever compressors this build has, and skip the rest.
target_compile_definitions(catch2-unittests
    PRIVATE NOP_COMPRESSOR_EXTENSION="$<TARGET_FILE:wiredtiger_nop_compress>"
)
add_dependencies(catch2-unittests wiredtiger_nop_compress)

if(ENABLE_SNAPPY AND NOT HAVE_BUILTIN_EXTENSION_SNAPPY)
    target_compile_definitions(catch2-unittests
        PRIVATE
            SNAPPY_EXTENSION="$<TARGET_FILE:wiredtiger_snappy>"
    )
    add_dependencies(catch2-unittests wiredtiger_snappy)
endif()

if(ENABLE_ZSTD AND NOT HAVE_BUILTIN_EXTENSION_ZSTD)
    target_compile_definitions(catch2-unittests
        PRIVATE
            ZSTD_EXTENSION="$<TARGET_FILE:wiredtiger_zstd>"
    )
    add_dependencies(catch2-unittests wiredtiger_zstd)
endif()

if(ENABLE_LZ4)
    target_compile_definitions(catch2-unittests
        PRIVATE
            LZ4_EXTENSION="$<TARGET_FILE:wiredtiger_lz4>"
    )
    add_dependencies(catch2-unittests wiredtiger_lz4)
endif()

add_test(NAME unittest COMMAND $<TARGET_FILE:catch2-unittests>)
set_tests_properties(unittest PROPERTIES LABELS "check;unittest")
