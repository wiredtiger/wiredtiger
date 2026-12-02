/*-
 * Copyright (c) 2014-present MongoDB, Inc.
 * Copyright (c) 2008-2014 WiredTiger, Inc.
 *	All rights reserved.
 *
 * See the file LICENSE for redistribution information.
 */

#ifndef _WIN32

#include <atomic>
#include <chrono>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include <catch2/catch.hpp>

#include "wiredtiger.h"
#include "wt_internal.h"
#include "../utils.h"
#include "../wrappers/connection_wrapper.h"
#include "layered_disagg_utils.h"
#include "../../utility/test_util.h"

/*
 * test_layered_snapshot_stress.cpp
 *
 * Concurrency stress for snapshot reads on a disaggregated follower racing checkpoint pickups.
 * Reader threads at snapshot isolation without a read timestamp continuously open fresh cursors,
 * binding stable content, while the main thread streams checkpoints through the deferral queue.
 * Every reader transaction must observe one atomic version across all keys, repeatably, and with
 * deferral enabled must never be refused. Any torn, drifting, or vanishing read fails the test.
 *
 * A second scenario runs the readers on a leader that steps down: every reader holds a snapshot
 * taken on the leader across the step-down and across the first checkpoint the node then receives
 * from the new leader, and must keep reading that snapshot.
 */

static const std::string TABLE_URI = "table:test_layered_snap_stress";
static const std::string LEADER_HOME = "WT_TEST.layered_snap_stress_leader";
static const std::string FOLLOWER_HOME = "WT_TEST.layered_snap_stress_follower";

static const std::string NODE_A_HOME = "WT_TEST.layered_snap_stress_node_a";
static const std::string NODE_B_HOME = "WT_TEST.layered_snap_stress_node_b";

static constexpr int NKEYS = 10;
static constexpr int NREADERS = 4;
static constexpr int NVERSIONS = 60;
static constexpr int NHANDOVERS = 4;
static constexpr int NVERSIONS_PER_ROLE = 10;

/*
 * step_down_state --
 *     Coordinates a step-down with the readers of the node stepping down.
 */
struct step_down_state {
    enum { LEADING, HOLD, STEPPED_DOWN, CHECKPOINT_DELIVERED };
    std::atomic<int> phase{LEADING};
    std::atomic<int> holding{0};      /* Readers holding a snapshot taken on the leader */
    std::atomic<uint64_t> spanned{0}; /* Transactions that read their snapshot in every phase */
};

/*
 * wait_for_phase --
 *     Wait for the step-down to reach a phase.
 */
static void
wait_for_phase(step_down_state *step_down, int phase, std::atomic<bool> *stop)
{
    while (!stop->load() && step_down->phase.load() < phase)
        std::this_thread::sleep_for(std::chrono::microseconds(100));
}

/*
 * put_version --
 *     Move every key to the given version in one transaction: readers must never see a mix.
 */
static void
put_version(WT_SESSION *session, int version, uint32_t ts)
{
    WT_CURSOR *cursor;
    char cfg[64], key[64], value[64];

    REQUIRE(session->open_cursor(session, TABLE_URI.c_str(), nullptr, nullptr, &cursor) == 0);
    REQUIRE(session->begin_transaction(session, nullptr) == 0);
    for (int i = 0; i < NKEYS; i++) {
        testutil_snprintf(key, sizeof(key), "key_%d", i);
        testutil_snprintf(value, sizeof(value), "v_%d", version);
        cursor->set_key(cursor, key);
        cursor->set_value(cursor, value);
        REQUIRE(cursor->insert(cursor) == 0);
    }
    testutil_snprintf(cfg, sizeof(cfg), "commit_timestamp=%x", ts);
    REQUIRE(session->commit_transaction(session, cfg) == 0);
    REQUIRE(cursor->close(cursor) == 0);
}

/*
 * reader --
 *     Read all keys twice per transaction through freshly opened cursors, checking that every value
 *     belongs to one version. Catch2 assertions cannot run off the main thread, so failures are
 *     recorded and checked after the join. When a step-down is being coordinated, a transaction
 *     begun on the leader reads again after the step-down, and a third time after the node has
 *     received a newer checkpoint.
 */
static void
reader(WT_CONNECTION *conn, std::atomic<bool> *stop, std::mutex *errors_mutex,
  std::vector<std::string> *errors, std::atomic<uint64_t> *transactions, step_down_state *step_down)
{
    WT_CURSOR *cursor;
    WT_SESSION *session;
    int passes, ret;
    char key[64];
    const char *value;
    std::string error, seen;
    bool leader_snapshot;

    if (conn->open_session(conn, nullptr, nullptr, &session) != 0) {
        std::lock_guard<std::mutex> lock(*errors_mutex);
        errors->push_back("reader failed to open a session");
        stop->store(true);
        return;
    }

    while (!stop->load() && error.empty()) {
        if ((ret = session->begin_transaction(session, nullptr)) != 0) {
            error = "begin_transaction failed: " + std::to_string(ret);
            break;
        }
        /* The step-down only starts once every reader is holding, so this snapshot predates it. */
        leader_snapshot = step_down != nullptr && step_down->phase.load() <= step_down_state::HOLD;
        passes = 2;
        seen.clear();
        for (int pass = 0; pass < passes && error.empty(); pass++) {
            if (pass == 1 && leader_snapshot && step_down->phase.load() == step_down_state::HOLD) {
                step_down->holding.fetch_add(1);
                wait_for_phase(step_down, step_down_state::STEPPED_DOWN, stop);
                passes = 3;
            } else if (pass == 2)
                wait_for_phase(step_down, step_down_state::CHECKPOINT_DELIVERED, stop);
            if ((ret = session->open_cursor(
                   session, TABLE_URI.c_str(), nullptr, nullptr, &cursor)) != 0) {
                error = "open_cursor failed: " + std::to_string(ret);
                break;
            }
            for (int i = 0; i < NKEYS; i++) {
                testutil_snprintf(key, sizeof(key), "key_%d", i);
                cursor->set_key(cursor, key);
                if ((ret = cursor->search(cursor)) != 0) {
                    error = "search failed or was refused: " + std::to_string(ret);
                    break;
                }
                if (cursor->get_value(cursor, &value) != 0) {
                    error = "get_value failed";
                    break;
                }
                if (seen.empty())
                    seen = value;
                else if (seen != value) {
                    error = "torn or drifting read: " + std::string(value) + " != " + seen;
                    break;
                }
            }
            (void)cursor->close(cursor);
        }
        (void)session->rollback_transaction(session, nullptr);
        if (error.empty()) {
            transactions->fetch_add(1);
            if (passes == 3 && !stop->load())
                step_down->spanned.fetch_add(1);
        }
    }

    if (!error.empty()) {
        std::lock_guard<std::mutex> lock(*errors_mutex);
        errors->push_back(error);
        stop->store(true);
    }
    (void)session->close(session, nullptr);
}

TEST_CASE("Layered follower: snapshot readers racing checkpoint pickups",
  "[layered_snapshot_pickup][layered_snapshot_stress]")
{
    /* Fresh homes with the page log store shared between leader and follower. */
    testutil_system("rm -rf %s %s && mkdir -p %s/kv_home %s && ln -s ../%s/kv_home %s/kv_home",
      LEADER_HOME.c_str(), FOLLOWER_HOME.c_str(), LEADER_HOME.c_str(), FOLLOWER_HOME.c_str(),
      LEADER_HOME.c_str(), FOLLOWER_HOME.c_str());

    connection_wrapper conn_leader_wrap(LEADER_HOME, layered_disagg_build_cfg("leader").c_str());
    WT_CONNECTION *conn_leader = conn_leader_wrap.get_wt_connection();
    WT_SESSION *session_leader = (WT_SESSION *)conn_leader_wrap.create_session();

    const char *table_cfg = "key_format=S,value_format=S,block_manager=disagg,type=layered";
    REQUIRE(session_leader->create(session_leader, TABLE_URI.c_str(), table_cfg) == 0);
    REQUIRE(conn_leader->set_timestamp(conn_leader, "oldest_timestamp=1") == 0);

    /* Baseline version sealed into the first checkpoint. */
    put_version(session_leader, 0, 0x10);
    layered_disagg_leader_checkpoint(conn_leader, session_leader, 0x10);

    connection_wrapper conn_follow_wrap(
      FOLLOWER_HOME, layered_disagg_build_cfg("follower").c_str());
    WT_CONNECTION *conn_follow = conn_follow_wrap.get_wt_connection();
    WT_SESSION *session_follow = (WT_SESSION *)conn_follow_wrap.create_session();
    REQUIRE(session_follow->create(session_follow, TABLE_URI.c_str(), table_cfg) == 0);

    put_version(session_follow, 0, 0x10);
    layered_disagg_pickup_latest_checkpoint(conn_follow, session_follow);

    std::atomic<bool> stop(false);
    std::atomic<uint64_t> transactions(0);
    std::mutex errors_mutex;
    std::vector<std::string> errors;
    std::vector<std::thread> readers;
    for (int i = 0; i < NREADERS; i++)
        readers.emplace_back(
          reader, conn_follow, &stop, &errors_mutex, &errors, &transactions, nullptr);

    /* Stream versions and checkpoints through the deferral queue while the readers run. */
    for (int version = 1; version < NVERSIONS && !stop.load(); version++) {
        uint32_t ts = (uint32_t)(0x10 + version);
        put_version(session_leader, version, ts);
        layered_disagg_leader_checkpoint(conn_leader, session_leader, ts);
        put_version(session_follow, version, ts);
        layered_disagg_pickup_latest_checkpoint(conn_follow, session_follow);
    }

    stop.store(true);
    for (auto &t : readers)
        t.join();

    {
        std::lock_guard<std::mutex> lock(errors_mutex);
        REQUIRE(errors == std::vector<std::string>());
    }

    /* The intended path must have run: readers finished transactions and deferred an adoption. */
    REQUIRE(transactions.load() > 0);
    {
        WT_CURSOR *stat_cursor;
        WT_SESSION *stat_session;
        int64_t deferred;

        REQUIRE(conn_follow->open_session(conn_follow, nullptr, nullptr, &stat_session) == 0);
        REQUIRE(stat_session->open_cursor(
                  stat_session, "statistics:", nullptr, nullptr, &stat_cursor) == 0);
        stat_cursor->set_key(stat_cursor, WT_STAT_CONN_DISAGG_CHECKPOINT_DEFER);
        REQUIRE(stat_cursor->search(stat_cursor) == 0);
        const char *desc, *pvalue;
        REQUIRE(stat_cursor->get_value(stat_cursor, &desc, &pvalue, &deferred) == 0);
        REQUIRE(deferred > 0);
        REQUIRE(stat_cursor->close(stat_cursor) == 0);
        REQUIRE(stat_session->close(stat_session, nullptr) == 0);
    }
}

/*
 * conn_stat --
 *     Read a connection statistic.
 */
static int64_t
conn_stat(WT_CONNECTION *conn, int key)
{
    WT_CURSOR *cursor;
    WT_SESSION *session;
    int64_t value;
    const char *desc, *pvalue;

    REQUIRE(conn->open_session(conn, nullptr, nullptr, &session) == 0);
    REQUIRE(session->open_cursor(session, "statistics:", nullptr, nullptr, &cursor) == 0);
    cursor->set_key(cursor, key);
    REQUIRE(cursor->search(cursor) == 0);
    REQUIRE(cursor->get_value(cursor, &desc, &pvalue, &value) == 0);
    REQUIRE(cursor->close(cursor) == 0);
    REQUIRE(session->close(session, nullptr) == 0);
    return (value);
}

/*
 * reader_threads --
 *     Stop and join the readers when the scope ends, including on a failed assertion.
 */
struct reader_threads {
    std::atomic<bool> stop{false};
    std::vector<std::thread> threads;

    ~reader_threads()
    {
        stop.store(true);
        for (auto &t : threads)
            t.join();
    }
};

TEST_CASE("Layered leader: snapshot readers across a step-down and a later checkpoint pickup",
  "[layered_snapshot_pickup][layered_snapshot_stress]")
{
    /* Fresh homes with the page log store shared between the two nodes. */
    testutil_system("rm -rf %s %s && mkdir -p %s/kv_home %s && ln -s ../%s/kv_home %s/kv_home",
      NODE_A_HOME.c_str(), NODE_B_HOME.c_str(), NODE_A_HOME.c_str(), NODE_B_HOME.c_str(),
      NODE_A_HOME.c_str(), NODE_B_HOME.c_str());

    connection_wrapper conn_a_wrap(NODE_A_HOME, layered_disagg_build_cfg("leader").c_str());
    connection_wrapper conn_b_wrap(NODE_B_HOME, layered_disagg_build_cfg("follower").c_str());
    WT_CONNECTION *conn[2] = {conn_a_wrap.get_wt_connection(), conn_b_wrap.get_wt_connection()};
    WT_SESSION *session[2] = {
      (WT_SESSION *)conn_a_wrap.create_session(), (WT_SESSION *)conn_b_wrap.create_session()};

    const char *table_cfg = "key_format=S,value_format=S,block_manager=disagg,type=layered";
    REQUIRE(session[0]->create(session[0], TABLE_URI.c_str(), table_cfg) == 0);
    REQUIRE(session[1]->create(session[1], TABLE_URI.c_str(), table_cfg) == 0);
    REQUIRE(conn[0]->set_timestamp(conn[0], "oldest_timestamp=1") == 0);

    int version = 0;
    uint32_t ts = 0x10;

    /*
     * The leader commits the next version and checkpoints it; the follower applies the same write,
     * as replication would, and picks the checkpoint up.
     */
    auto next_version = [&](int leader) {
        put_version(session[leader], ++version, ++ts);
        layered_disagg_leader_checkpoint(conn[leader], session[leader], ts);
        put_version(session[1 - leader], version, ts);
        layered_disagg_pickup_latest_checkpoint(conn[1 - leader], session[1 - leader]);
    };

    put_version(session[0], version, ts);
    layered_disagg_leader_checkpoint(conn[0], session[0], ts);
    put_version(session[1], version, ts);
    layered_disagg_pickup_latest_checkpoint(conn[1], session[1]);

    std::atomic<uint64_t> spanned(0), transactions(0);
    std::mutex errors_mutex;
    std::vector<std::string> errors;

    /* The nodes take turns leading; the readers always run on the node about to step down. */
    for (int handover = 0, leader = 0; handover < NHANDOVERS; handover++, leader = 1 - leader) {
        int follower = 1 - leader;
        step_down_state step_down;
        reader_threads readers;
        for (int i = 0; i < NREADERS; i++)
            readers.threads.emplace_back(reader, conn[leader], &readers.stop, &errors_mutex,
              &errors, &transactions, &step_down);

        for (int i = 0; i < NVERSIONS_PER_ROLE && !readers.stop.load(); i++)
            next_version(leader);

        /* Wait for every reader to hold a snapshot taken on the leader. */
        step_down.phase.store(step_down_state::HOLD);
        for (int waited_ms = 0; step_down.holding.load() < NREADERS; waited_ms++) {
            REQUIRE(!readers.stop.load());
            REQUIRE(waited_ms < 60000);
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }

        /* A version the readers cannot see goes into the last checkpoint before the step-down. */
        next_version(leader);
        REQUIRE(conn[leader]->reconfigure(conn[leader], "disaggregated=(role=follower)") == 0);
        step_down.phase.store(step_down_state::STEPPED_DOWN);

        /*
         * The other node takes over and its first checkpoint is delivered to the stepped-down node,
         * which must not adopt it while the readers hold their snapshots.
         */
        REQUIRE(conn[follower]->reconfigure(conn[follower], "disaggregated=(role=leader)") == 0);
        int64_t deferred = conn_stat(conn[leader], WT_STAT_CONN_DISAGG_CHECKPOINT_DEFER);
        next_version(follower);
        {
            /* A reader that failed released its snapshot: report that rather than the deferral. */
            std::lock_guard<std::mutex> lock(errors_mutex);
            REQUIRE(errors == std::vector<std::string>());
        }
        REQUIRE(conn_stat(conn[leader], WT_STAT_CONN_DISAGG_CHECKPOINT_DEFER) > deferred);
        step_down.phase.store(step_down_state::CHECKPOINT_DELIVERED);

        /* The readers carry on while the stepped-down node keeps picking up checkpoints. */
        for (int i = 0; i < NVERSIONS_PER_ROLE && !readers.stop.load(); i++)
            next_version(follower);

        /* A transaction must not span a step-up: stop the readers before their node leads again. */
        readers.stop.store(true);
        for (auto &t : readers.threads)
            t.join();
        readers.threads.clear();
        spanned.fetch_add(step_down.spanned.load());

        std::lock_guard<std::mutex> lock(errors_mutex);
        REQUIRE(errors == std::vector<std::string>());
    }

    /* Every reader held a leader's snapshot through every handover, and none was refused. */
    REQUIRE(transactions.load() > 0);
    REQUIRE(spanned.load() == (uint64_t)NREADERS * NHANDOVERS);
    for (int i = 0; i < 2; i++)
        REQUIRE(conn_stat(conn[i], WT_STAT_CONN_LAYERED_CURS_OPEN_STABLE_REFUSED) == 0);
}

#endif /* !_WIN32 */
