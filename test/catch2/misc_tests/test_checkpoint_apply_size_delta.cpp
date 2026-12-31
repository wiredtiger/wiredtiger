/*-
 * Copyright (c) 2014-present MongoDB, Inc.
 * Copyright (c) 2008-2014 WiredTiger, Inc.
 *	All rights reserved.
 *
 * See the file LICENSE for redistribution information.
 */

#include <catch2/catch.hpp>
#include <cstdint>

#include "wt_internal.h"
#include "wrappers/mock_session.h"

/*
 * Applying a checkpoint's size change to a disaggregated database size. Changes that stay within
 * bounds are applied exactly; the clamps for changes that leave the bounds are an accounting-bug
 * path that diagnostic builds assert on, so they are only exercised in release builds.
 */
TEST_CASE("Checkpoint apply size delta", "[checkpoint][disagg_size]")
{
    std::shared_ptr<mock_session> session_mock = mock_session::build_test_mock_session();
    WT_SESSION_IMPL *s = session_mock->get_wt_session_impl();
    const uint64_t floor = WT_MEGABYTE;

    SECTION("Within bounds")
    {
        REQUIRE(__ut_checkpoint_apply_size_delta(s, floor, 0, floor) == floor);
        REQUIRE(__ut_checkpoint_apply_size_delta(s, floor, 100, floor) == floor + 100);
        REQUIRE(__ut_checkpoint_apply_size_delta(s, floor + 100, -100, floor) == floor);
        REQUIRE(__ut_checkpoint_apply_size_delta(s, 50, -50, 0) == 0);
        REQUIRE(__ut_checkpoint_apply_size_delta(s, UINT64_MAX - 1, 1, 0) == UINT64_MAX);
        /* The most negative change, which cannot be negated as a signed value. */
        REQUIRE(__ut_checkpoint_apply_size_delta(s, UINT64_MAX, INT64_MIN, 0) == (uint64_t)INT64_MAX);
    }

#ifndef HAVE_DIAGNOSTIC
    SECTION("Below the floor clamps to the floor")
    {
        REQUIRE(__ut_checkpoint_apply_size_delta(s, floor + 10, -11, floor) == floor);
        REQUIRE(__ut_checkpoint_apply_size_delta(s, 10, -11, 0) == 0);
        REQUIRE(__ut_checkpoint_apply_size_delta(s, 0, INT64_MIN, 0) == 0);
        REQUIRE(__ut_checkpoint_apply_size_delta(s, floor - 1, 1, floor) == floor);
        REQUIRE(__ut_checkpoint_apply_size_delta(s, floor - 1, -1, floor) == floor);
    }

    SECTION("Past the largest value saturates instead of wrapping")
    {
        REQUIRE(__ut_checkpoint_apply_size_delta(s, UINT64_MAX, 1, 0) == UINT64_MAX);
        REQUIRE(__ut_checkpoint_apply_size_delta(s, UINT64_MAX - 5, INT64_MAX, 0) == UINT64_MAX);
    }
#endif
}
