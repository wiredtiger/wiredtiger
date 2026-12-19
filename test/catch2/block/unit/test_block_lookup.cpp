/*-
 * Copyright (c) 2014-present MongoDB, Inc.
 * Copyright (c) 2008-2014 WiredTiger, Inc.
 *	All rights reserved.
 *
 * See the file LICENSE for redistribution information.
 */

/*
 * [block_lookup]: block_open.c, block_disagg_open.c
 *
 * The connection's block lists hold local and disaggregated handles side by side. These tests open
 * one handle of each type under the same name, so both share a hash bucket, and check that each
 * open only adopts a handle of its own type.
 */

#include <catch2/catch.hpp>
#include <cstdint>

#include "wt_internal.h"
#include "wrappers/config_parser.h"
#include "wrappers/connection_wrapper.h"

namespace {

constexpr const char *BLOCK_NAME = "block_lookup";

/* The disaggregated open requires a page log handle, and closes it with the block. */
WT_PAGE_LOG_HANDLE stub_plh{};

int
stub_plh_close(WT_PAGE_LOG_HANDLE *, WT_SESSION *)
{
    return (0);
}

int
stub_open_handle(WT_PAGE_LOG *, WT_SESSION *, uint64_t, WT_PAGE_LOG_HANDLE **plhp)
{
    *plhp = &stub_plh;
    return (0);
}

struct block_lookup_fixture {
    connection_wrapper conn_wrapper;
    WT_SESSION_IMPL *session;
    WT_BTREE btree{};
    WT_DATA_HANDLE dhandle{};
    WT_PAGE_LOG page_log{};
    WT_DATA_HANDLE *saved_dhandle;
    config_parser local_cfg;

    block_lookup_fixture()
        : conn_wrapper("WT_TEST.block_lookup", "create"),
          local_cfg({{"allocation_size", "512"}, {"block_allocation", "best"},
            {"in_memory", "true"}, {"os_cache_dirty_max", "0"}, {"os_cache_max", "0"}})
    {
        session = conn_wrapper.create_session();

        /* The disaggregated open takes its table ID and page log from the session's btree. */
        stub_plh.plh_close = stub_plh_close;
        page_log.pl_open_handle = stub_open_handle;
        btree.page_log = &page_log;
        dhandle.handle = &btree;
        saved_dhandle = session->dhandle;
        session->dhandle = &dhandle;
    }

    ~block_lookup_fixture()
    {
        session->dhandle = saved_dhandle;
    }

    WT_BLOCK *
    open_local()
    {
        WT_BLOCK *block = nullptr;
        REQUIRE(__wt_block_open(session, BLOCK_NAME, WT_TIERED_OBJECTID_NONE,
                  local_cfg.get_config_array(), false, false, false, 0, nullptr, &block) == 0);
        return (block);
    }

    WT_BLOCK *
    open_disagg()
    {
        WT_BLOCK *block = nullptr;
        REQUIRE(__wti_block_disagg_open(session, BLOCK_NAME, nullptr, false, false, &block) == 0);
        return (block);
    }

    void
    close_local(WT_BLOCK *block)
    {
        REQUIRE(__wti_bm_close_block(session, block) == 0);
    }

    void
    close_disagg(WT_BLOCK *block)
    {
        REQUIRE(__wti_block_disagg_close(session, reinterpret_cast<WT_BLOCK_DISAGG *>(block)) == 0);
    }
};

} // namespace

TEST_CASE_METHOD(block_lookup_fixture, "block lookup only adopts its own type", "[block_lookup]")
{
    /* Match the local object ID, so the name and ID alone cannot tell the two handles apart. */
    btree.id = WT_TIERED_OBJECTID_NONE;

    SECTION("a local open skips a disaggregated handle")
    {
        WT_BLOCK *local = open_local();
        WT_BLOCK *disagg = open_disagg();
        REQUIRE(disagg != local);

        /* The disaggregated handle is now at the head of the bucket. */
        WT_BLOCK *found = open_local();
        CHECK(found == local);
        CHECK(local->ref == 2);
        CHECK(disagg->ref == 1);

        close_local(found);
        close_local(local);
        close_disagg(disagg);
    }

    SECTION("a disaggregated open skips a local handle")
    {
        WT_BLOCK *disagg = open_disagg();
        WT_BLOCK *local = open_local();
        REQUIRE(local != disagg);

        /* The local handle is now at the head of the bucket. */
        WT_BLOCK *found = open_disagg();
        CHECK(found == disagg);
        CHECK(disagg->ref == 2);
        CHECK(local->ref == 1);

        close_disagg(found);
        close_disagg(disagg);
        close_local(local);
    }
}

TEST_CASE_METHOD(
  block_lookup_fixture, "disaggregated lookup matches the table ID", "[block_lookup]")
{
    btree.id = 42;
    WT_BLOCK *old_table = open_disagg();

    /* A recreated table keeps the name but must not adopt the dropped table's handle. */
    btree.id = 43;
    WT_BLOCK *new_table = open_disagg();
    CHECK(new_table != old_table);

    close_disagg(new_table);
    close_disagg(old_table);
}
