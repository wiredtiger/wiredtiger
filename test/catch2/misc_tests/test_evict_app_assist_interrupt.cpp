/*-
 * Copyright (c) 2014-present MongoDB, Inc.
 * Copyright (c) 2008-2014 WiredTiger, Inc.
 *	All rights reserved.
 *
 * See the file LICENSE for redistribution information.
 */

#include <catch2/catch.hpp>

#include "wt_internal.h"
#include "../wrappers/connection_wrapper.h"

namespace {

struct eviction_interrupt_handler : WT_EVENT_HANDLER {
    /* Pointer to the session associated with this handler. */
    WT_SESSION *session = nullptr;

    /* The eviction check on which count to interrupt. */
    int interrupt_on_nth_check = 0;

    /* Count of how many times the eviction check has been called. */
    int check_count = 0;

    /* Source supplied with the interruption event. */
    WT_EVICTION_INTERRUPT_SOURCE source = WT_EVICTION_INTERRUPT_SOURCE_PAGE_LOCKED;
    bool source_received = false;
};

int
handle_general(
  WT_EVENT_HANDLER *handler, WT_CONNECTION *, WT_SESSION *session, WT_EVENT_TYPE type, void *arg)
{
    auto *handler_context = reinterpret_cast<eviction_interrupt_handler *>(handler);
    if (type != WT_EVENT_INTERRUPT_EVICTION || session != handler_context->session)
        return (0);

    if (arg != nullptr) {
        handler_context->source = *static_cast<WT_EVICTION_INTERRUPT_SOURCE *>(arg);
        handler_context->source_received = true;
    }

    ++handler_context->check_count;
    return (handler_context->check_count == handler_context->interrupt_on_nth_check ? -1 : 0);
}

void
run_app_assist_interrupt_test(int interrupt_on_nth_check, bool interruptible)
{
    eviction_interrupt_handler handler_context = {};
    handler_context.handle_general = handle_general;
    handler_context.interrupt_on_nth_check = interrupt_on_nth_check;

    connection_wrapper conn(
      "WT_TEST.evict_app_assist_interrupt", "create,statistics=(all)", &handler_context);
    WT_CONNECTION_IMPL *conn_impl = conn.get_wt_connection_impl();
    WT_SESSION_IMPL *session = conn.create_session();
    handler_context.session = &session->iface;
    uint64_t original_cache_size = 0, original_bytes_inmem = 0;
    uint64_t original_cache_max_wait_us = 0, original_session_cache_max_wait_us = 0;
    int ret = 0;
    int64_t app_evict_attempts = 0;
    int64_t app_assist_interruptions = 0;

    WT_WITH_LOCK_WAIT(session, &conn_impl->evict->evict_pass_lock, WT_SESSION_LOCKED_PASS, {
        original_cache_size = conn_impl->cache_size;
        original_bytes_inmem = conn_impl->cache->bytes_inmem;
        original_cache_max_wait_us = conn_impl->evict->cache_max_wait_us;
        original_session_cache_max_wait_us = session->cache_max_wait_us;
        app_evict_attempts = WT_STAT_CONN_READ(conn_impl->stats, eviction_app_attempt);
        app_assist_interruptions =
          WT_STAT_CONN_READ(conn_impl->stats, eviction_app_assist_interrupted);

        /* Apply synthetic cache pressure and wait limits for the test. */
        conn_impl->cache_size = 1024 * 1024;
        conn_impl->cache->bytes_inmem = 9 * 1024 * 1024;
        conn_impl->evict->cache_max_wait_us = 100 * WT_THOUSAND;
        session->cache_max_wait_us = 100 * WT_THOUSAND;

        ret = __wti_evict_app_assist_worker(session, false, false, interruptible, false);

        /* Restore real settings so background eviction cannot observe synthetic pressure or wait
         * limits. */
        conn_impl->cache->bytes_inmem = original_bytes_inmem;
        conn_impl->cache_size = original_cache_size;
        conn_impl->evict->cache_max_wait_us = original_cache_max_wait_us;
        session->cache_max_wait_us = original_session_cache_max_wait_us;
    });

    CHECK(ret == WT_ROLLBACK);
    REQUIRE(handler_context.check_count == interrupt_on_nth_check);
    CHECK(handler_context.source_received);
    CHECK(handler_context.source == WT_EVICTION_INTERRUPT_SOURCE_APP_ASSIST);
    CHECK(WT_STAT_CONN_READ(conn_impl->stats, eviction_app_attempt) == app_evict_attempts);
    CHECK(WT_STAT_CONN_READ(conn_impl->stats, eviction_app_assist_interrupted) ==
      app_assist_interruptions + 1);
}

} // namespace

TEST_CASE("Application-assisted eviction checks for operation interruption between page attempts",
  "[evict]")
{
    SECTION("interruption before the first page attempt")
    {
        run_app_assist_interrupt_test(/*interrupt_on_nth_check=*/1, /*interruptible=*/true);
    }

    SECTION("interruption after the first page attempt")
    {
        run_app_assist_interrupt_test(/*interrupt_on_nth_check=*/2, /*interruptible=*/true);
    }

    SECTION("mandatory eviction can be interrupted")
    {
        run_app_assist_interrupt_test(/*interrupt_on_nth_check=*/1, /*interruptible=*/false);
    }
}
