/*-
 * Copyright (c) 2014-present MongoDB, Inc.
 * Copyright (c) 2008-2014 WiredTiger, Inc.
 *	All rights reserved.
 *
 * See the file LICENSE for redistribution information.
 */
#include <algorithm>
#include <cstring>
#include <string>
#include <vector>

#include <catch2/catch.hpp>

#include "wiredtiger.h"
#include "wt_internal.h"
#include "../../utils.h"
#include "../../wrappers/connection_wrapper.h"

constexpr size_t first_modify_offset = 12;
constexpr size_t modify_len = 4;

static std::string
make_key(size_t i)
{
    char buf[32];
    std::snprintf(buf, sizeof(buf), "k%08" WT_SIZET_FMT, i);
    return buf;
}

/* The row number sits in the first 12 bytes, which the modifies below never touch. */
static std::string
make_value(size_t i)
{
    char buf[32];
    std::snprintf(buf, sizeof(buf), "row%08" WT_SIZET_FMT "_", i);
    return std::string(buf) + std::string(100, 'x');
}

static std::string
apply_modify(std::string value, size_t round)
{
    value.replace(first_modify_offset + round * modify_len, modify_len, modify_len,
      static_cast<char>('A' + round));
    return value;
}

static void
insert_all(WT_SESSION *session, WT_CURSOR *cursor, size_t nrows)
{
    REQUIRE(session->begin_transaction(session, nullptr) == 0);
    for (size_t i = 0; i < nrows; i++) {
        auto key = make_key(i);
        auto value = make_value(i);
        cursor->set_key(cursor, key.c_str());
        cursor->set_value(cursor, value.c_str());
        REQUIRE(cursor->insert(cursor) == 0);
    }
    REQUIRE(session->commit_transaction(session, nullptr) == 0);
}

static void
modify_all(WT_SESSION *session, WT_CURSOR *cursor, size_t nrows, size_t round)
{
    const std::string replacement(modify_len, static_cast<char>('A' + round));
    WT_MODIFY mod = {};
    mod.data.data = replacement.data();
    mod.data.size = replacement.size();
    mod.offset = first_modify_offset + round * modify_len;
    mod.size = modify_len;

    REQUIRE(session->begin_transaction(session, nullptr) == 0);
    for (size_t i = 0; i < nrows; i++) {
        auto key = make_key(i);
        cursor->set_key(cursor, key.c_str());
        REQUIRE(cursor->modify(cursor, &mod, 1) == 0);
    }
    REQUIRE(session->commit_transaction(session, nullptr) == 0);
}

static int64_t
get_batch_allocations(WT_SESSION *session, const char *uri)
{
    WT_CURSOR *stat_cursor = nullptr;
    const std::string stat_uri = std::string("statistics:") + uri;
    REQUIRE(session->open_cursor(session, stat_uri.c_str(), nullptr, nullptr, &stat_cursor) == 0);

    const char *desc = nullptr, *pvalue = nullptr;
    int64_t value = 0;
    stat_cursor->set_key(stat_cursor, WT_STAT_DSRC_CURSOR_NEXT_RAW_KV_BATCH_ALLOCATIONS);
    REQUIRE(stat_cursor->search(stat_cursor) == 0);
    REQUIRE(stat_cursor->get_value(stat_cursor, &desc, &pvalue, &value) == 0);
    REQUIRE(stat_cursor->close(stat_cursor) == 0);
    return value;
}

/* Walk the whole table in batches and check every item once the call that returned it is done. */
static void
check_batches(WT_CURSOR *cursor, size_t batch_size, const std::vector<std::string> &expected)
{
    REQUIRE(cursor->reset(cursor) == 0);

    std::vector<WT_ITEM> keys(batch_size), values(batch_size);
    size_t total = 0, high_water_mark = 0;
    int ret = 0;
    for (;;) {
        size_t n = 0;
        ret = cursor->next_raw_key_value_batch(cursor, keys.data(), values.data(), batch_size, &n);
        if (ret != 0)
            break;

        REQUIRE(total + n <= expected.size());
        for (size_t i = 0; i < n; i++) {
            const std::string key = make_key(total + i);
            /*
             * The bare item is unaware it's a C-style string and counts the trailing NULL. Same for
             * the value comparison below.
             */
            REQUIRE(keys[i].size == key.size() + 1);
            REQUIRE(memcmp(keys[i].data, key.c_str(), keys[i].size) == 0);

            const std::string &value = expected[total + i];
            REQUIRE(values[i].size == value.size() + 1);
            REQUIRE(memcmp(values[i].data, value.c_str(), values[i].size) == 0);
        }
        total += n;
        if (n > high_water_mark)
            high_water_mark = n;
    }
    REQUIRE(ret == WT_NOTFOUND);
    REQUIRE(total == expected.size());
    if (batch_size > 1)
        REQUIRE(high_water_mark > 1);
}

TEST_CASE("next_raw_key_value_batch_modify", "[cursor]")
{
    connection_wrapper conn(DB_HOME, "create,statistics=(all)");
    WT_SESSION *session = &conn.create_session()->iface;
    const char *uri = "file:f.wt";
    REQUIRE(session->create(session, uri, "key_format=S,value_format=S") == 0);

    WT_CURSOR *cursor = nullptr;
    REQUIRE(session->open_cursor(session, uri, nullptr, nullptr, &cursor) == 0);

    const size_t nrows = 200;
    const size_t batch_sizes[] = {1, 7, 64};
    insert_all(session, cursor, nrows);

    std::vector<std::string> expected;
    for (size_t i = 0; i < nrows; i++)
        expected.push_back(make_value(i));

    /* Values that live in an update are returned in place, so nothing should be copied. */
    int64_t before = get_batch_allocations(session, uri);
    for (size_t batch_size : batch_sizes)
        check_batches(cursor, batch_size, expected);
    REQUIRE(get_batch_allocations(session, uri) == before);

    /* Two modifies per row, so every value has to be rebuilt from a chain. */
    for (size_t round = 0; round < 2; round++) {
        modify_all(session, cursor, nrows, round);
        for (size_t i = 0; i < nrows; i++)
            expected[i] = apply_modify(expected[i], round);
    }

    before = get_batch_allocations(session, uri);
    for (size_t batch_size : batch_sizes)
        check_batches(cursor, batch_size, expected);
    REQUIRE(get_batch_allocations(session, uri) > before);

    REQUIRE(cursor->close(cursor) == 0);
    REQUIRE(session->close(session, nullptr) == 0);
}
