/*-
 * Copyright (c) 2014-present MongoDB, Inc.
 * Copyright (c) 2008-2014 WiredTiger, Inc.
 *	All rights reserved.
 *
 * See the file LICENSE for redistribution information.
 */

/*
 * These tests exercise the layered-cursor helpers that read their per-operation state from a
 * WTI_CLAYERED_OP. They drive those helpers over plain file: cursors, without any leader/follower
 * role machinery or a disaggregated checkpoint.
 *
 * The helpers under test are file-static, so we #include cur_layered.c and call them by name
 * instead of going through exported wrappers. A real layered: cursor cannot be opened in this
 * configuration (it would require the disaggregated storage / page-log path), but the helpers
 * themselves only need a session, a couple of positioned cursors, an op->collator, and an op back
 * pointer to a WTI_CURSOR_LAYERED for CUR2S(). All of that we can stand up by hand.
 */

#include <catch2/catch.hpp>

#include "wiredtiger.h"
#include "wt_internal.h"
#include "utils.h"
#include "wrappers/connection_wrapper.h"

/*
 * Pull in the file-static helpers under test. The exported functions in cur_layered.c are declared
 * extern "C" through wt_internal.h, so the definitions compiled in here resolve against the same
 * symbols as the linked library.
 */
#include "src/cursor/cur_layered.c"

namespace {

/*
 * make_op --
 *     Build a WTI_CLAYERED_OP (and its backing WTI_CURSOR_LAYERED) on the stack. The helpers under
 *     test reach the session via CUR2S(op->clayered), so the only field the layered cursor needs is
 *     iface.session. Everything else is zeroed; collator NULL means default lexicographic ordering.
 */
void
make_op(WTI_CLAYERED_OP &op, WTI_CURSOR_LAYERED &clayered, WT_SESSION_IMPL *session)
{
    memset(&clayered, 0, sizeof(clayered));
    memset(&op, 0, sizeof(op));

    clayered.iface.session = &session->iface;

    op.clayered = &clayered;
    op.collator = nullptr;
}

/*
 * open_file_cursor --
 *     Create a row-store file: table and return an open cursor on it.
 */
WT_CURSOR *
open_file_cursor(WT_SESSION *session, const char *uri)
{
    REQUIRE(session->create(session, uri, "key_format=S,value_format=S") == 0);
    WT_CURSOR *cursor = nullptr;
    REQUIRE(session->open_cursor(session, uri, nullptr, nullptr, &cursor) == 0);
    return cursor;
}

/*
 * close_and_drop --
 *     Close a cursor and force-drop its backing table. connection_wrapper's cleanup only removes a
 *     fixed set of file names, so the tables created here must be dropped explicitly; otherwise the
 *     leftover files trip "file exists" warnings when Catch2 re-runs the test body per SECTION.
 */
void
close_and_drop(WT_SESSION *session, WT_CURSOR *cursor, const char *uri)
{
    REQUIRE(cursor->close(cursor) == 0);
    REQUIRE(session->drop(session, uri, "force=true") == 0);
}

} // namespace

TEST_CASE("Layered op: cursor compare orders constituent keys", "[layered][layered_op]")
{
    connection_wrapper conn(DB_HOME);
    WT_SESSION_IMPL *session_impl = conn.create_session();
    WT_SESSION *session = &session_impl->iface;

    const char *uri1 = "file:layered_op_c1.wt";
    const char *uri2 = "file:layered_op_c2.wt";
    WT_CURSOR *c1 = open_file_cursor(session, uri1);
    WT_CURSOR *c2 = open_file_cursor(session, uri2);

    WTI_CLAYERED_OP op;
    WTI_CURSOR_LAYERED clayered;
    make_op(op, clayered, session_impl);

    int cmp = 0;

    SECTION("first key sorts before second key")
    {
        c1->set_key(c1, "a");
        c2->set_key(c2, "b");
        REQUIRE(__clayered_cursor_compare(&op, c1, c2, &cmp) == 0);
        REQUIRE(cmp < 0);
    }

    SECTION("first key sorts after second key")
    {
        c1->set_key(c1, "b");
        c2->set_key(c2, "a");
        REQUIRE(__clayered_cursor_compare(&op, c1, c2, &cmp) == 0);
        REQUIRE(cmp > 0);
    }

    SECTION("equal keys compare equal")
    {
        c1->set_key(c1, "same-key");
        c2->set_key(c2, "same-key");
        REQUIRE(__clayered_cursor_compare(&op, c1, c2, &cmp) == 0);
        REQUIRE(cmp == 0);
    }

    SECTION("comparison uses byte order, not length")
    {
        /* "ab" sorts after "aa" even though "aaa" is longer, proving a lexicographic compare. */
        c1->set_key(c1, "ab");
        c2->set_key(c2, "aaa");
        REQUIRE(__clayered_cursor_compare(&op, c1, c2, &cmp) == 0);
        REQUIRE(cmp > 0);
    }

    SECTION("comparison leaves its inputs unchanged")
    {
        c1->set_key(c1, "a");
        c2->set_key(c2, "b");

        const WTI_CLAYERED_OP op_before = op;
        const WT_ITEM key1_before = c1->key;
        const WT_ITEM key2_before = c2->key;

        REQUIRE(__clayered_cursor_compare(&op, c1, c2, &cmp) == 0);

        /* The compare only reads its inputs; the op and both cursor keys must be untouched. */
        REQUIRE(memcmp(&op, &op_before, sizeof(op)) == 0);
        REQUIRE(memcmp(&c1->key, &key1_before, sizeof(c1->key)) == 0);
        REQUIRE(memcmp(&c2->key, &key2_before, sizeof(c2->key)) == 0);
    }

    close_and_drop(session, c1, uri1);
    close_and_drop(session, c2, uri2);
}

TEST_CASE(
  "Layered op: get_current selects the smaller/larger positioned cursor", "[layered][layered_op]")
{
    connection_wrapper conn(DB_HOME);
    WT_SESSION_IMPL *session_impl = conn.create_session();
    WT_SESSION *session = &session_impl->iface;

    /*
     * __clayered_get_current looks at op->ingest / op->stable, requiring them to be truly
     * positioned (WT_CURSTD_KEY_INT). We stand in two file: cursors for the ingest and stable
     * constituents, insert one key into each, and search to position them.
     */
    const char *ingest_uri = "file:layered_op_ingest.wt";
    const char *stable_uri = "file:layered_op_stable.wt";
    WT_CURSOR *ingest = open_file_cursor(session, ingest_uri);
    WT_CURSOR *stable = open_file_cursor(session, stable_uri);

    auto insert_one = [&](WT_CURSOR *cursor, const char *key, const char *value) {
        cursor->set_key(cursor, key);
        cursor->set_value(cursor, value);
        REQUIRE(cursor->insert(cursor) == 0);
    };

    auto position_at = [&](WT_CURSOR *cursor, const char *key) {
        cursor->set_key(cursor, key);
        REQUIRE(cursor->search(cursor) == 0);
        REQUIRE(F_ISSET(cursor, WT_CURSTD_KEY_INT));
    };

    insert_one(ingest, "i", "ingest-value");
    insert_one(stable, "s", "stable-value");

    WTI_CLAYERED_OP op;
    WTI_CURSOR_LAYERED clayered;
    make_op(op, clayered, session_impl);
    op.ingest = ingest;
    op.stable = stable;

    SECTION("smallest picks the lower key (ingest 'i' < stable 's')")
    {
        position_at(ingest, "i");
        position_at(stable, "s");
        REQUIRE(__clayered_get_current(&op, true) == 0);
        REQUIRE(clayered.current_cursor == ingest);
    }

    SECTION("largest picks the higher key (stable 's' > ingest 'i')")
    {
        position_at(ingest, "i");
        position_at(stable, "s");
        REQUIRE(__clayered_get_current(&op, false) == 0);
        REQUIRE(clayered.current_cursor == stable);
    }

    SECTION("only stable positioned -> stable is current")
    {
        position_at(stable, "s");
        REQUIRE(__clayered_get_current(&op, true) == 0);
        REQUIRE(clayered.current_cursor == stable);
    }

    SECTION("no ingest cursor -> stable only")
    {
        position_at(ingest, "i");
        position_at(stable, "s");
        op.ingest = nullptr;
        REQUIRE(__clayered_get_current(&op, true) == 0);
        /* With no ingest cursor, stable is the only candidate even though 'i' < 's'. */
        REQUIRE(clayered.current_cursor == stable);
    }

    close_and_drop(session, ingest, ingest_uri);
    close_and_drop(session, stable, stable_uri);
}

TEST_CASE("Layered op: stable-only batch decodes each value once", "[layered][layered_op]")
{
    connection_wrapper conn(DB_HOME);
    WT_SESSION_IMPL *session_impl = conn.create_session();
    WT_SESSION *session = &session_impl->iface;

    const char *uri = "file:layered_op_batch.wt";
    REQUIRE(session->create(session, uri, "key_format=S,value_format=u") == 0);
    WT_CURSOR *stable = nullptr;
    REQUIRE(session->open_cursor(session, uri, nullptr, nullptr, &stable) == 0);

    /*
     * The stored bytes: an ordinary value, and a value that starts with the tombstone bytes plus
     * the escape byte appended on encode. Decoded, the second is three bytes.
     */
    const uint8_t plain[] = {'p', 'l', 'a', 'i', 'n'};
    const uint8_t escaped[] = {0x14, 0x14, 0x14, 0x14};
    auto insert = [&](const char *key, const uint8_t *data, size_t size) {
        WT_ITEM value{};
        value.data = data;
        value.size = size;
        stable->set_key(stable, key);
        stable->set_value(stable, &value);
        REQUIRE(stable->insert(stable) == 0);
    };
    insert("a", plain, sizeof(plain));
    insert("b", escaped, sizeof(escaped));
    REQUIRE(stable->reset(stable) == 0);

    WTI_CLAYERED_OP op;
    WTI_CURSOR_LAYERED clayered;
    make_op(op, clayered, session_impl);
    op.stable = stable;
    clayered.stable_cursor = stable;

    WT_ITEM keys[2] = {}, values[2] = {};
    size_t n = 0;

    SECTION("with stable tombstone encoding, each value is decoded exactly once")
    {
        F_SET(&S2C(session_impl)->disaggregated_storage, WT_DISAGG_STABLE_TOMBSTONE_ENCODING);
        REQUIRE(__clayered_next_raw_kv_batch_stable(&op, keys, values, 2, &n) == 0);
        REQUIRE(n == 2);

        REQUIRE(values[0].size == sizeof(plain));
        REQUIRE(memcmp(values[0].data, plain, sizeof(plain)) == 0);
        REQUIRE(values[1].size == 3);

        /* The layered cursor reports the last row, decoded once more than the stable cursor. */
        REQUIRE(clayered.current_cursor == stable);
        REQUIRE(clayered.iface.key.size == keys[1].size);
        REQUIRE(memcmp(clayered.iface.key.data, keys[1].data, keys[1].size) == 0);
        REQUIRE(clayered.iface.value.size == 3);
        REQUIRE(memcmp(clayered.iface.value.data, escaped, 3) == 0);
    }

    SECTION("without stable tombstone encoding, nothing is stripped")
    {
        F_CLR(&S2C(session_impl)->disaggregated_storage, WT_DISAGG_STABLE_TOMBSTONE_ENCODING);
        REQUIRE(__clayered_next_raw_kv_batch_stable(&op, keys, values, 2, &n) == 0);
        REQUIRE(n == 2);
        REQUIRE(values[1].size == sizeof(escaped));
        REQUIRE(clayered.iface.value.size == sizeof(escaped));
    }

    SECTION("with no values requested, the layered cursor value is still decoded")
    {
        F_SET(&S2C(session_impl)->disaggregated_storage, WT_DISAGG_STABLE_TOMBSTONE_ENCODING);
        REQUIRE(__clayered_next_raw_kv_batch_stable(&op, keys, nullptr, 2, &n) == 0);
        REQUIRE(n == 2);
        REQUIRE(clayered.iface.value.size == 3);
    }

    close_and_drop(session, stable, uri);
}

TEST_CASE("Layered op: stable-only batch conflict on the first row keeps stable current",
  "[layered][layered_op]")
{
    connection_wrapper conn(DB_HOME);
    WT_SESSION_IMPL *session_impl = conn.create_session();
    WT_SESSION *session = &session_impl->iface;
    WT_SESSION *prepare_session = &conn.create_session()->iface;

    const char *uri = "file:layered_op_conflict.wt";
    WT_CURSOR *stable = open_file_cursor(session, uri);
    REQUIRE(session->begin_transaction(session, nullptr) == 0);
    for (const char *key : {"k1", "k2"}) {
        stable->set_key(stable, key);
        stable->set_value(stable, "v");
        REQUIRE(stable->insert(stable) == 0);
    }
    REQUIRE(session->commit_transaction(session, "commit_timestamp=10") == 0);
    REQUIRE(stable->reset(stable) == 0);

    /* Prepare an update on the first key, then read after the prepare timestamp. */
    WT_CURSOR *prepare_cursor = nullptr;
    REQUIRE(
      prepare_session->open_cursor(prepare_session, uri, nullptr, nullptr, &prepare_cursor) == 0);
    REQUIRE(prepare_session->begin_transaction(prepare_session, nullptr) == 0);
    prepare_cursor->set_key(prepare_cursor, "k1");
    prepare_cursor->set_value(prepare_cursor, "prepared");
    REQUIRE(prepare_cursor->update(prepare_cursor) == 0);
    REQUIRE(prepare_session->prepare_transaction(prepare_session, "prepare_timestamp=20") == 0);
    REQUIRE(session->begin_transaction(session, "read_timestamp=25") == 0);

    WTI_CLAYERED_OP op;
    WTI_CURSOR_LAYERED clayered;
    make_op(op, clayered, session_impl);
    op.stable = stable;
    clayered.stable_cursor = stable;

    WT_ITEM keys[2] = {}, values[2] = {};
    size_t n = 0;
    REQUIRE(__clayered_next_raw_kv_batch_stable(&op, keys, values, 2, &n) == WT_PREPARE_CONFLICT);
    REQUIRE(n == 0);

    /* The stable cursor keeps its position, so it must still be the current constituent. */
    REQUIRE(clayered.current_cursor == stable);
    REQUIRE(__clayered_constituent_positioned(stable));

    /* Once the prepared transaction is gone, the walk resumes on the same key. */
    REQUIRE(prepare_session->rollback_transaction(prepare_session, nullptr) == 0);
    REQUIRE(__clayered_next_raw_kv_batch_stable(&op, keys, values, 2, &n) == 0);
    REQUIRE(n == 2);
    REQUIRE(strcmp(static_cast<const char *>(keys[0].data), "k1") == 0);
    REQUIRE(clayered.current_cursor == stable);

    REQUIRE(session->rollback_transaction(session, nullptr) == 0);
    REQUIRE(prepare_cursor->close(prepare_cursor) == 0);
    close_and_drop(session, stable, uri);
    REQUIRE(prepare_session->close(prepare_session, nullptr) == 0);
}
