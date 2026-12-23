/*-
 * Copyright (c) 2014-present MongoDB, Inc.
 * Copyright (c) 2008-2014 WiredTiger, Inc.
 *	All rights reserved.
 *
 * See the file LICENSE for redistribution information.
 */

#include <catch2/catch.hpp>

#include "wt_internal.h"
#include "wrappers/connection_wrapper.h"

TEST_CASE("Only consecutive empty follower walks delay eviction", "[evict_walk_budget]")
{
    WT_EVICT evict{};
    WTI_EVICT_QUEUE urgent{};
    WTI_EVICT_ENTRY entry{};
    evict.evict_urgent_queue = &urgent;
    evict.flags = WT_EVICT_CACHE_DIRTY_HARD | WT_EVICT_CACHE_UPDATES_HARD;

    for (unsigned int i = 1; i < WTI_EVICT_EMPTY_WALKS; ++i) {
        __evict_update_empty_walks(&evict, true, true, false);
        REQUIRE(evict.empty_walks < WTI_EVICT_EMPTY_WALKS);
    }
    __evict_update_empty_walks(&evict, true, true, true);
    REQUIRE(evict.empty_walks == WTI_EVICT_EMPTY_WALKS - 1);
    /* An urgent page does not interrupt the streak of empty ordinary walks. */
    urgent.evict_queue = urgent.evict_current = &entry;
    urgent.evict_candidates = 1;
    __evict_update_empty_walks(&evict, true, true, false);
    REQUIRE(evict.empty_walks == WTI_EVICT_EMPTY_WALKS);

    __evict_update_empty_walks(&evict, true, true, true);
    REQUIRE(evict.empty_walks == WTI_EVICT_EMPTY_WALKS);
    __evict_update_empty_walks(&evict, true, true, false);
    REQUIRE(evict.empty_walks > WTI_EVICT_EMPTY_WALKS);

    SECTION("Productive or incomplete walk")
    {
        __evict_update_empty_walks(&evict, true, false, false);
    }
    SECTION("Interrupted after an ordinary admission")
    {
        __evict_update_empty_walks(&evict, true, false, true);
    }
    SECTION("Step up")
    {
        __evict_update_empty_walks(&evict, false, true, true);
    }
    SECTION("Total cache pressure")
    {
        evict.flags |= WT_EVICT_CACHE_CLEAN_HARD;
        __evict_update_empty_walks(&evict, true, true, true);
    }
    REQUIRE(evict.empty_walks == 0);
}

TEST_CASE("Eviction walk budget scales with cache share", "[evict_walk_budget]")
{
    struct {
        uint32_t target;
        bool clean, clean_only, enabled;
        uint64_t tree, cache, min_pages;
    } cases[] = {
      {1, true, true, false, 100, 100, 10},
      {20, true, true, false, 100, 100, 200},
      {1, true, true, true, 0, 100, 100},
      {1, true, true, true, 1, 100, 109},
      {1, true, true, true, 20, 100, 280},
      {1, true, true, true, 50, 100, 550},
      {1, true, true, true, 100, 100, 1000},
      {1, true, true, true, 200, 100, 1000},
      {50, true, true, true, 50, 100, 550},
      {50, true, true, true, 55, 100, 595},
      {1, true, true, true, 100, 0, 10},
      {200, true, true, true, 20, 100, 2000},
      {1, false, false, true, 50, 100, 100},
      {20, false, false, true, 50, 100, 2000},
      {20, true, false, false, 100, 100, 2000},
      {20, true, false, true, 20, 100, 2000},
    };

    for (const auto &c : cases) {
        INFO("target=" << c.target << " clean=" << c.clean << " clean_only=" << c.clean_only
                       << " enabled=" << c.enabled << " tree=" << c.tree << " cache=" << c.cache);
        REQUIRE(__evict_min_walk_pages(
                  c.target, c.clean, c.clean_only, c.enabled, c.tree, c.cache) == c.min_pages);
    }
}

TEST_CASE("Eviction walk budget is opt-in and can be reconfigured", "[evict_walk_budget]")
{
    SECTION("Default and reconfiguration")
    {
        connection_wrapper wrapper(".", "create");
        WT_CONNECTION *conn = wrapper.get_wt_connection();
        WT_CONNECTION_IMPL *conn_impl = wrapper.get_wt_connection_impl();

        REQUIRE_FALSE(
          __wt_atomic_load_bool_relaxed(&conn_impl->evict_config.cache_share_walk_budget));
        REQUIRE(conn->reconfigure(conn, "eviction=(cache_share_walk_budget=true)") == 0);
        REQUIRE(__wt_atomic_load_bool_relaxed(&conn_impl->evict_config.cache_share_walk_budget));
        REQUIRE(conn->reconfigure(conn, "eviction=(threads_min=1)") == 0);
        REQUIRE(__wt_atomic_load_bool_relaxed(&conn_impl->evict_config.cache_share_walk_budget));
        REQUIRE(conn->reconfigure(conn, "eviction=(cache_share_walk_budget=false)") == 0);
        REQUIRE_FALSE(
          __wt_atomic_load_bool_relaxed(&conn_impl->evict_config.cache_share_walk_budget));
    }

    SECTION("Enable at connection open")
    {
        connection_wrapper wrapper(".", "create,eviction=(cache_share_walk_budget=true)");
        WT_CONNECTION_IMPL *conn_impl = wrapper.get_wt_connection_impl();

        REQUIRE(__wt_atomic_load_bool_relaxed(&conn_impl->evict_config.cache_share_walk_budget));
    }
}
