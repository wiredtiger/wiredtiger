/*-
 * Copyright (c) 2014-present MongoDB, Inc.
 * Copyright (c) 2008-2014 WiredTiger, Inc.
 *	All rights reserved.
 *
 * See the file LICENSE for redistribution information.
 */

#include <catch2/catch.hpp>

#include <algorithm>
#include <memory>
#include <string>

#include "wt_internal.h"
#include "../../utils.h"
#include "../../wrappers/connection_wrapper.h"

static const std::string HOME = "WT_TEST.btcur_seek";
static const char *URI = "file:btcur_seek.wt";

/* The table holds keys k10 through k50 in steps of 10. */
static std::string
key(int rank)
{
    std::string k = std::to_string(rank);
    return ("k" + std::string(2 - std::min<size_t>(2, k.size()), '0') + k);
}

/*
 * open_with_data --
 *     Open a connection on the committed keys, either in insert lists or, after a checkpoint and
 *     reopen, on disk pages.
 */
static std::unique_ptr<connection_wrapper>
open_with_data(bool on_page)
{
    utils::wiredtiger_cleanup(HOME);
    {
        auto conn = std::make_unique<connection_wrapper>(HOME, "create");
        WT_CONNECTION *wt_conn = conn->get_wt_connection();
        WT_SESSION *session = (WT_SESSION *)conn->create_session();
        WT_CURSOR *cursor;

        REQUIRE(wt_conn->set_timestamp(wt_conn, "oldest_timestamp=1,stable_timestamp=1") == 0);
        REQUIRE(session->create(session, URI, "key_format=S,value_format=S") == 0);
        REQUIRE(session->open_cursor(session, URI, nullptr, nullptr, &cursor) == 0);
        REQUIRE(session->begin_transaction(session, nullptr) == 0);
        for (int rank = 10; rank <= 50; rank += 10) {
            const std::string k = key(rank);
            cursor->set_key(cursor, k.c_str());
            cursor->set_value(cursor, "v");
            REQUIRE(cursor->insert(cursor) == 0);
        }
        REQUIRE(session->commit_transaction(session, "commit_timestamp=a") == 0);
        REQUIRE(cursor->close(cursor) == 0);

        if (!on_page)
            return (conn);
        REQUIRE(wt_conn->set_timestamp(wt_conn, "stable_timestamp=a") == 0);
        REQUIRE(session->checkpoint(session, nullptr) == 0);
        conn->clear_do_cleanup();
    }
    return (std::make_unique<connection_wrapper>(HOME, "create"));
}

/*
 * prepare --
 *     Prepare updates to the given keys on a separate session.
 */
static WT_SESSION *
prepare(connection_wrapper &conn, std::initializer_list<int> ranks)
{
    WT_SESSION *session = (WT_SESSION *)conn.create_session();
    WT_CURSOR *cursor;

    REQUIRE(session->open_cursor(session, URI, nullptr, nullptr, &cursor) == 0);
    REQUIRE(session->begin_transaction(session, nullptr) == 0);
    for (int rank : ranks) {
        const std::string k = key(rank);
        cursor->set_key(cursor, k.c_str());
        cursor->set_value(cursor, "prepared");
        REQUIRE(cursor->update(cursor) == 0);
    }
    REQUIRE(cursor->close(cursor) == 0);
    REQUIRE(session->prepare_transaction(session, "prepare_timestamp=14") == 0);
    return (session);
}

/*
 * reader --
 *     Open a cursor in a transaction that reads above the prepare timestamp.
 */
static WT_CURSOR *
reader(connection_wrapper &conn)
{
    WT_SESSION *session = (WT_SESSION *)conn.create_session();
    WT_CURSOR *cursor;

    REQUIRE(session->open_cursor(session, URI, nullptr, nullptr, &cursor) == 0);
    REQUIRE(session->begin_transaction(session, "read_timestamp=1e") == 0);
    return (cursor);
}

/*
 * seek --
 *     Seek from a key, returning the error and the key the cursor is on.
 */
static std::pair<int, std::string>
seek(WT_CURSOR *cursor, int rank, bool next, bool inclusive)
{
    std::string k = key(rank);
    WT_ITEM item;

    WT_CLEAR(item);
    item.data = k.c_str();
    item.size = k.size() + 1;
    int ret = __wti_curfile_seek(cursor, &item, next, inclusive);
    if (ret != 0 && ret != WT_PREPARE_CONFLICT)
        return {ret, ""};
    return {ret, std::string(static_cast<const char *>(cursor->key.data))};
}

/*
 * step --
 *     Move the cursor, returning the error and the key it moved to.
 */
static std::pair<int, std::string>
step(WT_CURSOR *cursor, bool next)
{
    int ret = next ? cursor->next(cursor) : cursor->prev(cursor);
    if (ret != 0)
        return {ret, ""};
    const char *k;
    REQUIRE(cursor->get_key(cursor, &k) == 0);
    return {0, k};
}

TEST_CASE("Seek keeps its position on a prepared record and retries it", "[btcur_seek]")
{
    const bool on_page = GENERATE(false, true);
    const bool next = GENERATE(true, false);
    /* Seek from the prepared key itself, or from just before it. */
    const bool exact = GENERATE(true, false);
    const int rank = exact ? 30 : (next ? 25 : 35);

    auto conn = open_with_data(on_page);
    WT_SESSION *prepared = prepare(*conn, {30});
    WT_CURSOR *cursor = reader(*conn);

    CHECK(seek(cursor, rank, next, true) == std::make_pair(WT_PREPARE_CONFLICT, key(30)));

    /* A retry re-reads the blocked record. */
    CHECK(step(cursor, next).first == WT_PREPARE_CONFLICT);

    REQUIRE(prepared->rollback_transaction(prepared, nullptr) == 0);
    CHECK(step(cursor, next) == std::make_pair(0, key(30)));
    CHECK(step(cursor, next) == std::make_pair(0, key(next ? 40 : 20)));
}

TEST_CASE("Seek never reads a record on the other side of the key", "[btcur_seek]")
{
    const bool on_page = GENERATE(false, true);
    auto conn = open_with_data(on_page);
    WT_SESSION *prepared = prepare(*conn, {10, 30, 50});
    WT_CURSOR *cursor = reader(*conn);

    CHECK(seek(cursor, 30, true, false) == std::make_pair(0, key(40)));
    CHECK(seek(cursor, 35, true, true) == std::make_pair(0, key(40)));
    CHECK(seek(cursor, 55, true, true).first == WT_NOTFOUND);
    CHECK(seek(cursor, 30, false, false) == std::make_pair(0, key(20)));
    CHECK(seek(cursor, 25, false, true) == std::make_pair(0, key(20)));
    CHECK(seek(cursor, 5, false, true).first == WT_NOTFOUND);

    REQUIRE(prepared->rollback_transaction(prepared, nullptr) == 0);
}

TEST_CASE("Seek honors the cursor's bounds", "[btcur_seek]")
{
    auto conn = open_with_data(false);
    /* Prepare the excluded bound keys, so reading outside the bounds conflicts. */
    WT_SESSION *prepared = prepare(*conn, {20, 40});
    WT_CURSOR *cursor = reader(*conn);

    const std::string lower = key(20), upper = key(40);
    cursor->set_key(cursor, lower.c_str());
    REQUIRE(cursor->bound(cursor, "bound=lower,inclusive=false") == 0);
    cursor->set_key(cursor, upper.c_str());
    REQUIRE(cursor->bound(cursor, "bound=upper,inclusive=false") == 0);

    CHECK(seek(cursor, 20, true, true) == std::make_pair(0, key(30)));

    /* A start key before the bounds starts from the bound; one past them finds nothing. */
    CHECK(seek(cursor, 5, true, true) == std::make_pair(0, key(30)));
    CHECK(seek(cursor, 55, false, true) == std::make_pair(0, key(30)));
    CHECK(seek(cursor, 55, true, true).first == WT_NOTFOUND);
    CHECK(seek(cursor, 5, false, true).first == WT_NOTFOUND);

    REQUIRE(prepared->rollback_transaction(prepared, nullptr) == 0);
}
