/*-
 * Public Domain 2014-present MongoDB, Inc.
 * Public Domain 2008-2014 WiredTiger, Inc.
 *
 * This is free and unencumbered software released into the public domain.
 *
 * Anyone is free to copy, modify, publish, use, compile, sell, or
 * distribute this software, either in source code form or as a compiled
 * binary, for any purpose, commercial or non-commercial, and by any
 * means.
 *
 * In jurisdictions that recognize copyright laws, the author or authors
 * of this software dedicate any and all copyright interest in the
 * software to the public domain. We make this dedication for the benefit
 * of the public at large and to the detriment of our heirs and
 * successors. We intend this dedication to be an overt act of
 * relinquishment in perpetuity of all present and future rights to this
 * software under copyright law.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND,
 * EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF
 * MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT.
 * IN NO EVENT SHALL THE AUTHORS BE LIABLE FOR ANY CLAIM, DAMAGES OR
 * OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE,
 * ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR
 * OTHER DEALINGS IN THE SOFTWARE.
 */

#include "format.h"
#include <poll.h>
#include <sys/mman.h>

/*
 * disagg_redirect_output --
 *     Redirect output to a file in the run directory, unless running quietly.
 */
static void
disagg_redirect_output(const char *output_file)
{
    char path[256];

    testutil_snprintf(path, sizeof(path), "%s/%s", g.home, output_file);

    printf("===> Output will be written to %s\n", path);
    printf("     (If you want to watch live, run: tail -f %s)\n\n", path);
    fflush(stdout);

    if (freopen(path, "w", stdout) == NULL)
        testutil_die(errno, "freopen stdout %s", path);
    if (dup2(fileno(stdout), fileno(stderr)) == -1)
        testutil_die(errno, "dup2 stderr->stdout");

    __wt_stream_set_no_buffer(stdout);
    __wt_stream_set_no_buffer(stderr);
}

/*
 * disagg_teardown_multi_node --
 *     Wait for and clean up any follower processes if we're in multi-node disagg mode.
 */
void
disagg_teardown_multi_node(void)
{
    if (!disagg_is_multi_node())
        return;

    if (g.follower_pid > 0) { /* Parent: leader */
        /* Wait for the follower process to exit. */
        track("Waiting for follower to finish execution.", 0ULL);
        testutil_timeout_wait(720, g.follower_pid);
        g.follower_pid = 0;
    }
    close(g.disagg_multi_sync_socket);
    testutil_check(munmap(g.disagg_multi_db_hash, sizeof(DISAGG_MULTI_DB_HASH)));
    g.disagg_multi_db_hash = NULL;
}

/*
 * disagg_setup_multi_node --
 *     Set up the environment for multi-node disagg, forking follower processes as needed.
 */
void
disagg_setup_multi_node(void)
{
    pid_t pid;
    int sv[2];
    char follower_home[256];

    if (!disagg_is_multi_node())
        return;

    testutil_snprintf(follower_home, sizeof(follower_home), "%s/follower", g.home);
    memset(&g.checkpoint_metadata, 0, sizeof(g.checkpoint_metadata));

    /*
     * Create required dir before forking to avoid parent/child races. Skip on reopen, since the run
     * directories already exist.
     */
    if (!g.reopen) {
        testutil_recreate_dir(g.home);
        testutil_mkdir(follower_home);
    }

    /* Initialize a shared page log directory path for all nodes. */
    testutil_snprintf(g.home_page_log, sizeof(g.home_page_log), "%s", g.home);
    /*
     * Allocate a shared memory region to hold hash values shared between leader and follower
     * processes, used by disagg multi node tests to validate data consistency.
     */
    g.disagg_multi_db_hash = mmap(NULL, sizeof(DISAGG_MULTI_DB_HASH), PROT_READ | PROT_WRITE,
      MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    testutil_assert_errno(g.disagg_multi_db_hash != MAP_FAILED);

    /* Create a socket pair for leader-follower synchronization.*/
    if (socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == -1)
        testutil_die(errno, "Failed to create socket pair for leader-follower sync");

    fflush(NULL);
    pid = fork();
    testutil_assert_errno(pid >= 0);
    if (pid == 0) { /* Child: follower */
        progname = "t[follower]";
        config_single(NULL, "disagg.mode=follower", true);
        path_setup(follower_home);
        disagg_redirect_output("follower.out");
        close(sv[0]);
        g.disagg_multi_sync_socket = sv[1];
    } else { /* Parent: leader */
        progname = "t[leader]";
        config_single(NULL, "disagg.mode=leader", true);
        disagg_redirect_output("leader.out");
        close(sv[1]);
        g.disagg_multi_sync_socket = sv[0];
    }

    g.follower_pid = pid;
}

/*
 * disagg_multi_sync_point --
 *     Synchronization point in disagg multi-node setup for leader-follower. The wait is bounded: if
 *     the other process never arrives (its workers are stalled), waiting forever would surface only
 *     as a silent CI idle-timeout with no diagnostics, so dump state and abort instead.
 */
static void
disagg_multi_sync_point(WT_SESSION *session)
{
    struct pollfd pfd;
    char send = 'S'; /* S for sync */
    int ret;
    char recv;

    /* Signal from leader or follower to synchronize. */
    if (write(g.disagg_multi_sync_socket, &send, 1) != 1)
        testutil_die(errno, "disagg_multi_sync_point: write");

    track("Reached sync point. Waiting for other process...", 0ULL);

    /*
     * Wait for synchronization signal from the other process, with a 30-minute bound. The bound is
     * deliberately far above the lag we expect: followers have been seen trailing the leader by
     * more than ten minutes even in release builds (FIXME-WT-18605), and this guard exists to turn
     * a permanent stall into a failure with diagnostics, not to police lag.
     */
    pfd.fd = g.disagg_multi_sync_socket;
    pfd.events = POLLIN;
    do {
        ret = poll(&pfd, 1, 30 * 60 * WT_THOUSAND);
    } while (ret == -1 && errno == EINTR);

    if (ret == 1) {
        if (read(g.disagg_multi_sync_socket, &recv, 1) != 1)
            testutil_die(errno, "disagg_multi_sync_point: wrong read content");
        return;
    }
    if (ret == -1)
        testutil_die(errno, "disagg_multi_sync_point: poll failure");

    abort_with_state_dump(
      session->connection, "multi-node sync point not reached within 30 minutes");
}

/*
 * disagg_sync_multi_node --
 *     Synchronization point in disagg multi-node setup for leader-follower data validation.
 */
void
disagg_sync_multi_node(WT_SESSION *session)
{
    uint64_t hash = 0;
    if (!disagg_is_multi_node())
        return;

    if (GV(DISAGG_MULTI_VALIDATION)) {
        hash = checksum_database(session);
        if (g.disagg_leader)
            g.disagg_multi_db_hash->leader_hash = hash;
        else
            g.disagg_multi_db_hash->follower_hash = hash;
    }

    /* Initial synchronization between leader and follower processes. */
    disagg_multi_sync_point(session);

    if (GV(DISAGG_MULTI_VALIDATION)) {
        /*
         * If there's a mismatch, then we're going to assert. Before we do, preserve the state of
         * ingest and stable tables.
         */

        bool hash_match =
          g.disagg_multi_db_hash->leader_hash == g.disagg_multi_db_hash->follower_hash;
        if (!hash_match && GV(DISAGG_PRESERVE))
            testutil_disagg_preserve(session->connection, "preserve", g.stable_timestamp);

        /* Exit synchronization between leader and follower processes. */
        disagg_multi_sync_point(session);

        /* Assert after sync point to ensure both nodes have preserved the data. */
        testutil_assert(hash_match);
    }
}

/*
 * disagg_is_multi_node --
 *     Return true if disagg is configured for multi-node.
 */
bool
disagg_is_multi_node(void)
{
    const char *page_log;
    bool disagg_enabled;

    page_log = GVS(DISAGG_PAGE_LOG);
    disagg_enabled = (strcmp(page_log, "off") != 0 && strcmp(page_log, "none") != 0);

    return (disagg_enabled && GV(DISAGG_MULTI));
}

/*
 * disagg_is_mode_switch --
 *     Check if disagg is configured to use "switch" mode.
 */
bool
disagg_is_mode_switch(void)
{
    return (g.disagg_storage_config && strcmp(GVS(DISAGG_MODE), "switch") == 0);
}

/*
 * stepdown_workers_drained --
 *     Return true once every worker's most recent commit is past step_down_ts, proving no worker
 *     can commit at or below the boundary again. Only commits the workers have completed count:
 *     querying WT's all_durable would miss a timestamp a worker has allocated but not yet given to
 *     timestamp_transaction, letting the drain finish early and that commit land behind stable.
 *     Timer-based runs are required (enforced at configuration): a worker that exhausts its
 *     operation count stops committing and would stall the drain.
 */
static bool
stepdown_workers_drained(wt_timestamp_t step_down_ts)
{
    return (timestamp_minimum_committed() >= step_down_ts);
}

/*
 * stepdown_writers_paused --
 *     Return true once every worker has acknowledged the write pause. An acknowledgment is only
 *     published with no transaction in flight, so once all workers have acknowledged, no write is
 *     in progress and none can start until the pause is lifted.
 */
static bool
stepdown_writers_paused(void)
{
    TINFO **tlp;
    bool ack;

    if (tinfo_list == NULL)
        return (true);
    for (tlp = tinfo_list; *tlp != NULL; ++tlp) {
        ack = __wt_atomic_load_bool_v_acquire(&(*tlp)->pause_ack);
        if (!ack)
            return (false);
    }
    return (true);
}

/*
 * stepdown_pause_worker_writes --
 *     Pause worker writes. Clear any stale acknowledgment first so the wait below only sees
 *     acknowledgments published after the pause was raised; workers only publish while the pause is
 *     set, so the clear cannot race a concurrent acknowledgment.
 */
static void
stepdown_pause_worker_writes(void)
{
    TINFO **tlp;

    if (tinfo_list != NULL)
        for (tlp = tinfo_list; *tlp != NULL; ++tlp)
            __wt_atomic_store_bool_v_release(&(*tlp)->pause_ack, false);
    __wt_atomic_store_bool_v_release(&g.stepdown_pause_writes, true);
}

/*
 * disagg_stepdown_drain_dump_stragglers --
 *     On drain timeout, dump each worker's last published commit timestamp relative to step_down_ts
 *     so a genuinely hung worker can be told apart from one still slowly committing under load.
 */
static void
disagg_stepdown_drain_dump_stragglers(wt_timestamp_t step_down_ts)
{
    TINFO **tlp;
    wt_timestamp_t commit_ts;

    if (tinfo_list == NULL)
        return;
    for (tlp = tinfo_list; *tlp != NULL; ++tlp) {
        commit_ts = __wt_atomic_load_uint64_acquire(&(*tlp)->commit_ts);
        if (commit_ts == WT_TS_NONE || commit_ts < step_down_ts)
            track_msg("[stepdown] straggler: thread %d commit_ts=%" PRIu64 " (step_down_ts=%" PRIu64
                      ")",
              (*tlp)->id, commit_ts, step_down_ts);
    }
}

#define STEPDOWN_PREPARE_URI "layered:format_stepdown_prepare"
#define STEPDOWN_PREPARE_SETUP_ATTEMPTS 100

/*
 * __stepdown_prepare_setup_txn --
 *     Write a batch of fixture values, retrying the transaction on transient rollback.
 */
static wt_timestamp_t
__stepdown_prepare_setup_txn(
  WT_CURSOR *cursor, const char *const rows[][2], size_t nrows, bool prepare)
{
    WT_SESSION *session;
    wt_timestamp_t ts;
    size_t i;
    int attempt, ret;

    session = cursor->session;
    for (attempt = 1;; ++attempt) {
        testutil_check(session->begin_transaction(session, NULL));
        for (i = 0, ret = 0; i < nrows && ret == 0; ++i) {
            cursor->set_key(cursor, rows[i][0]);
            cursor->set_value(cursor, rows[i][1]);
            ret = cursor->insert(cursor);
        }

        if (ret != 0)
            testutil_check(session->rollback_transaction(session, NULL));
        else {
            ts = next_timestamp(session);
            if (prepare) {
                testutil_check(
                  session->timestamp_transaction_uint(session, WT_TS_TXN_TYPE_PREPARE, ts));
                /* Allocate fixture IDs from the high end, away from the worker IDs. */
                testutil_check(session->prepared_id_transaction_uint(session, UINT64_MAX - ts));
                ret = session->prepare_transaction(session, NULL);
                if (ret != 0)
                    testutil_check(session->rollback_transaction(session, NULL));
            } else {
                testutil_check(
                  session->timestamp_transaction_uint(session, WT_TS_TXN_TYPE_COMMIT, ts));
                /* Commit rolls back the transaction on failure. */
                ret = session->commit_transaction(session, NULL);
            }
            if (ret == 0) {
                if (attempt > 1)
                    track_msg("[stepdown] prepared test setup succeeded on attempt %d", attempt);
                return (ts);
            }
        }

        if ((ret != WT_ROLLBACK && ret != WT_CACHE_FULL) ||
          attempt == STEPDOWN_PREPARE_SETUP_ATTEMPTS)
            testutil_die(ret, "step-down prepared test setup for key %s failed after %d attempts",
              rows[0][0], attempt);
        __wt_sleep(0, 10 * WT_THOUSAND);
    }
}

/*
 * __stepdown_prepare_read --
 *     Check that the scan returns the expected key and value.
 */
static void
__stepdown_prepare_read(WT_CURSOR *cursor, const char *expected_key, const char *expected_value)
{
    const char *key, *value;

    testutil_check(cursor->next(cursor));
    testutil_check(cursor->get_key(cursor, &key));
    testutil_check(cursor->get_value(cursor, &value));
    testutil_assertfmt(strcmp(key, expected_key) == 0 && strcmp(value, expected_value) == 0,
      "expected %s=%s, read %s=%s", expected_key, expected_value, key, value);
}

/*
 * __stepdown_prepare_start --
 *     Prepare two writes and return the later prepare timestamp.
 */
static wt_timestamp_t
__stepdown_prepare_start(WT_SESSION *commit, WT_SESSION *rollback)
{
    static const char *const initial[][2] = {{"a", "anchor"}, {"b", "original"}, {"c", "original"}};
    static const char *const committed[][2] = {{"c", "committed"}};
    static const char *const rolled_back[][2] = {{"b", "rolled back"}};
    WT_CURSOR *cursor;

    testutil_check(commit->open_cursor(commit, STEPDOWN_PREPARE_URI, NULL, NULL, &cursor));
    (void)__stepdown_prepare_setup_txn(cursor, initial, WT_ELEMENTS(initial), false);
    (void)__stepdown_prepare_setup_txn(cursor, committed, WT_ELEMENTS(committed), true);

    testutil_check(rollback->open_cursor(rollback, STEPDOWN_PREPARE_URI, NULL, NULL, &cursor));
    return (__stepdown_prepare_setup_txn(cursor, rolled_back, WT_ELEMENTS(rolled_back), true));
}

/*
 * __stepdown_prepare_block_reader --
 *     Leave a positioned reader blocked on a prepared update.
 */
static void
__stepdown_prepare_block_reader(WT_CURSOR *reader, wt_timestamp_t ts)
{
    int ret;
    char config[64];

    testutil_snprintf(config, sizeof(config), "read_timestamp=%" PRIx64, ts);
    testutil_check(reader->session->begin_transaction(reader->session, config));
    __stepdown_prepare_read(reader, "a", "anchor");
    ret = reader->next(reader);
    testutil_assertfmt(
      ret == WT_PREPARE_CONFLICT, "expected a prepare conflict, got %s", wiredtiger_strerror(ret));
}

/*
 * __stepdown_prepare_verify --
 *     Verify the blocked scan resumes and a new follower snapshot sees the committed change.
 */
static void
__stepdown_prepare_verify(WT_CURSOR *reader, wt_timestamp_t read_ts)
{
    WT_SESSION *session;
    char config[64];

    session = reader->session;
    __stepdown_prepare_read(reader, "b", "original");
    __stepdown_prepare_read(reader, "c", "original");
    testutil_assert(reader->next(reader) == WT_NOTFOUND);
    testutil_check(session->rollback_transaction(session, NULL));

    testutil_snprintf(config, sizeof(config), "read_timestamp=%" PRIx64, read_ts);
    testutil_check(session->begin_transaction(session, config));
    __stepdown_prepare_read(reader, "a", "anchor");
    __stepdown_prepare_read(reader, "b", "original");
    __stepdown_prepare_read(reader, "c", "committed");
    testutil_assert(reader->next(reader) == WT_NOTFOUND);
    testutil_check(session->rollback_transaction(session, NULL));
}

/* !!!
 * disagg_async_stepdown --
 *     Perform an async step-down while worker threads are still live:
 *     1. Stop the checkpoint and timestamp threads so they cannot interfere.
 *     2. Prepare writes in a dedicated table.
 * 3. Write lock: capture step_down_ts, advance g.timestamp past it, and notify WT via
 *        set_timestamp(step_down_timestamp) - all under the lock so WT begins enforcing the
 *        boundary before any new timestamps are handed out. WT rolls back in-flight write
 *        transactions while setting the stepdown_ts; threads unblocked from the write lock get ts
 *        values > step_down_ts.
 *     4. Drain the workers' transactions at or below step_down_ts.
 * 5. Let the workers keep writing above the boundary for a window, exercising post-step-down
 *        leader writes.
 *     6. Pause worker writes, then position a reader on a prepare conflict and resolve the
 *        prepared writes.
 *     7. Pin stable at step_down_ts and take the step-down checkpoint; with writes paused it sees
 *        only the bounded set of pages at the boundary.
 *     8. Reconfigure to follower, pick up the checkpoint and verify the reads before resuming
 *        worker writes.
 */
void
disagg_async_stepdown(wt_thread_t *checkpoint_tid, wt_thread_t *timestamp_tid)
{
    SAP sap;
    WT_CURSOR *reader;
    WT_SESSION *commit, *read_session, *rollback, *session;
    wt_timestamp_t prepare_ts, resolve_ts, stable_after, step_down_ts;
    uint64_t drain_polls;
    char config[128];

    memset(&sap, 0, sizeof(sap));
    wt_wrap_open_session(g.wts_conn, &sap, NULL, NULL, &session);

    track_msg("[stepdown] stopping checkpoint and timestamp threads");

    /*
     * Stop the checkpoint thread before notifying WT. An uncontrolled checkpoint taken after
     * notification could land stable at the wrong boundary.
     */
    if (g.checkpoint_config == CHECKPOINT_ON) {
        __wt_atomic_store_bool_v_relaxed(&g.checkpoint_quit, true);
        testutil_check(__wt_thread_join(NULL, checkpoint_tid));
    }

    /*
     * Stop the timestamp thread before notifying WT. It must not advance stable past step_down_ts
     * after we pin it below.
     */
    if (g.transaction_timestamps_config) {
        __wt_atomic_store_bool_v_relaxed(&g.timestamp_quit, true);
        testutil_check(__wt_thread_join(NULL, timestamp_tid));
    }

    testutil_check(session->create(session, STEPDOWN_PREPARE_URI,
      "key_format=S,value_format=S,block_manager=disagg,type=layered"));
    testutil_check(g.wts_conn->open_session(g.wts_conn, NULL, NULL, &commit));
    testutil_check(g.wts_conn->open_session(g.wts_conn, NULL, NULL, &rollback));
    testutil_check(g.wts_conn->open_session(g.wts_conn, NULL, NULL, &read_session));
    testutil_check(
      read_session->open_cursor(read_session, STEPDOWN_PREPARE_URI, NULL, NULL, &reader));
    prepare_ts = __stepdown_prepare_start(commit, rollback);

    /*
     * Write lock: prevents any new timestamp from being allocated while we capture step_down_ts,
     * bump g.timestamp past it, and notify WT. Holding the lock through the set_timestamp call
     * ensures WT begins enforcing the boundary before any new allocations are handed out. Threads
     * currently holding the read lock (mid-allocation) finish first; threads waiting for the read
     * lock unblock after we release and get ts values strictly above step_down_ts.
     */
    lock_writelock(session, &g.timestamp_lock);
    step_down_ts = g.timestamp;
    /*
     * Reserve step_down_ts + 1 and step_down_ts + 2 as a gap; all allocations now yield ts >
     * step_down_ts.
     */
    g.timestamp += 2;
    testutil_snprintf(config, sizeof(config), "step_down_timestamp=%" PRIx64, step_down_ts);
    testutil_check(g.wts_conn->set_timestamp(g.wts_conn, config));
    lock_writeunlock(session, &g.timestamp_lock);

    track_msg(
      "[stepdown] notified WT at ts=%" PRIu64 "; draining in-flight transactions", step_down_ts);

    /*
     * Drain: wait until every in-flight transaction at or below step_down_ts has committed or been
     * rolled back. A worker that grabbed a commit timestamp before the boundary but is still
     * inside WT's commit path (e.g. stalled making room in a full cache) holds up the whole drain,
     * so the budget has to cover a slow commit under load, not just message latency. Timeout after
     * 120 seconds; a permanently hung worker is caught by the 15-minute abort in the outer spin
     * loop.
     */
    for (drain_polls = 120 * WT_THOUSAND / 250; drain_polls > 0; --drain_polls) {
        if (stepdown_workers_drained(step_down_ts))
            break;
        __wt_sleep(0, 250 * WT_THOUSAND);
    }
    if (drain_polls == 0)
        disagg_stepdown_drain_dump_stragglers(step_down_ts);
    testutil_assertfmt(
      drain_polls > 0, "step-down drain timed out at step_down_ts=%" PRIu64, step_down_ts);
    track_msg("[stepdown] drain complete after %" PRIu64 "ms",
      (120 * WT_THOUSAND / 250 - drain_polls) * 250);

    /*
     * Let the workers keep writing above the boundary for a window: post-step-down leader writes
     * are routed either to ingest or to both and this exercises either one of the configurations
     * before the checkpoint.
     */
    track_msg("[stepdown] post-drain ingest write window");
    __wt_sleep(DISAGG_STEPDOWN_INGEST_WINDOW_SEC, 0);

    /*
     * Pause worker writes and wait until every worker acknowledges with no transaction in flight,
     * guaranteeing no writer is still active (e.g. stuck in eviction) when the checkpoint starts.
     */
    track_msg("[stepdown] pausing worker writes");
    stepdown_pause_worker_writes();
    for (drain_polls = 60 * WT_THOUSAND / 250; drain_polls > 0; --drain_polls) {
        if (stepdown_writers_paused())
            break;
        __wt_sleep(0, 250 * WT_THOUSAND);
    }
    testutil_assertfmt(
      drain_polls > 0, "step-down write pause timed out at step_down_ts=%" PRIu64, step_down_ts);
    track_msg(
      "[stepdown] writes paused after %" PRIu64 "ms", (60 * WT_THOUSAND / 250 - drain_polls) * 250);

    /*
     * Wait for the pause before opening the probe snapshot, so it cannot overtake an in-flight
     * worker commit. Allocate a resolution timestamp newer than the worker readers' timestamps.
     */
    __stepdown_prepare_block_reader(reader, prepare_ts);
    resolve_ts = next_timestamp(session);
    testutil_check(commit->timestamp_transaction_uint(commit, WT_TS_TXN_TYPE_COMMIT, resolve_ts));
    testutil_check(commit->timestamp_transaction_uint(commit, WT_TS_TXN_TYPE_DURABLE, resolve_ts));
    testutil_check(commit->commit_transaction(commit, NULL));
    testutil_snprintf(config, sizeof(config), "rollback_timestamp=%" PRIx64, resolve_ts);
    testutil_check(rollback->rollback_transaction(rollback, config));
    testutil_check(commit->close(commit, NULL));
    testutil_check(rollback->close(rollback, NULL));

    /*
     * Pin stable at exactly step_down_ts. Use prepare_commit_lock consistent with timestamp_once().
     * The subsequent checkpoint captures exactly this boundary.
     */
    testutil_snprintf(config, sizeof(config), "stable_timestamp=%" PRIx64, step_down_ts);
    lock_writelock(session, &g.prepare_commit_lock);
    testutil_check(g.wts_conn->set_timestamp(g.wts_conn, config));
    lock_writeunlock(session, &g.prepare_commit_lock);
    g.stable_timestamp = step_down_ts;

    /*
     * Step-down checkpoint: worker writes are paused and stable is pinned at step_down_ts, so the
     * checkpoint captures exactly the content up to the cut-over with no concurrent writes
     * competing for cache.
     */
    track_msg("[stepdown] taking step-down checkpoint");
    testutil_check(session->checkpoint(session, NULL));

    testutil_check(timestamp_query("get=stable", &stable_after));
    testutil_assertfmt(stable_after == step_down_ts,
      "step-down checkpoint: stable=%" PRIu64 " != step_down_ts=%" PRIu64, stable_after,
      step_down_ts);
    track_msg("[stepdown] checkpoint verified");

    /*
     * Reset the leader-side KEK push history. This races with disagg_key_rotation() appending to or
     * reading the same history on its own thread; both sides serialize on key_push_lock.
     */
    disagg_key_history_clear();

    /* Complete the role transition while the workers are read-only. */
    track_msg("[role change] leader -> follower (async)");
    __wt_atomic_store_bool_v_release(&g.disagg_leader, false);
    testutil_check(g.wts_conn->reconfigure(g.wts_conn, "disaggregated=(role=follower)"));

    /*
     * Pick up the latest checkpoint while workers are still paused; it reconfigures the connection.
     */
    follower_read_latest_checkpoint();

    __stepdown_prepare_verify(reader, resolve_ts);
    testutil_check(read_session->close(read_session, NULL));
    track_msg("[stepdown] prepared resolution and follower reads verified");

    /* Re-enable worker writes; they now run as follower writes into ingest. */
    __wt_atomic_store_bool_v_release(&g.stepdown_pause_writes, false);

    /* Reset the quit flags now that the threads are joined. */
    __wt_atomic_store_bool_v_relaxed(&g.checkpoint_quit, false);
    __wt_atomic_store_bool_v_relaxed(&g.timestamp_quit, false);

    wt_wrap_close_session(session);
}

/*
 * disagg_stepdown_thread --
 *     Thread wrapper for disagg_async_stepdown(). Runs the step-down in the background so the
 *     operations() spin loop continues ticking (track_ops) while the drain proceeds. Sets
 *     args->done under a release barrier once the step-down and role transition are complete.
 */
WT_THREAD_RET
disagg_stepdown_thread(void *arg)
{
    STEPDOWN_ARGS *args;

    args = (STEPDOWN_ARGS *)arg;
    disagg_async_stepdown(args->checkpoint_tid, args->timestamp_tid);
    __wt_atomic_store_bool_v_release(&args->done, true);
    return (WT_THREAD_RET_VALUE);
}

/*
 * disagg_switch_roles --
 *     Toggle the current disagg role between "leader" and "follower". With async step-down the
 *     leader -> follower transition happens inside operations(), so this only performs step-up.
 */
void
disagg_switch_roles(void)
{
    SAP sap;
    WT_SESSION *session;

    memset(&sap, 0, sizeof(sap));
    wt_wrap_open_session(g.wts_conn, &sap, NULL, NULL, &session);

    /* Perform step-up or step-down. */
    __wt_atomic_store_bool_v_release(&g.disagg_leader, !g.disagg_leader);

    if (!g.disagg_leader) {
        /* Stepping down: [leader -> follower]. */

        /*
         * The async path completes the step-down inside operations() (the background step-down
         * thread reconfigures to follower and flips g.disagg_leader), so only the synchronous path
         * steps down here.
         */
        testutil_assert(!GV(DISAGG_STEPDOWN_ASYNC));

        /*
         * Reset the leader-side KEK push history. The async path clears it itself inside
         * disagg_async_stepdown(); this is the synchronous path's counterpart.
         */
        disagg_key_history_clear();

        track_msg("[role change] leader -> follower (sync)");
        timestamp_sync_threads_commit_ts();
        timestamp_once(session, false, false);
        testutil_check(session->checkpoint(session, NULL));
        testutil_check(g.wts_conn->reconfigure(g.wts_conn, "disaggregated=(role=follower)"));
        follower_read_latest_checkpoint();
        wts_prepare_discover(g.wts_conn);
    } else {
        /* Stepping up: [follower -> leader] */
        track_msg("[role change] follower -> leader");

        /*
         * Push stable past the follower phase's commits before stepping up; otherwise eviction
         * couldn't reconcile pages holding updates newer than stable, and those pages would stay
         * pinned in cache during step-up.
         */
        timestamp_sync_threads_commit_ts();
        timestamp_once(session, false, false);

        testutil_check(g.wts_conn->reconfigure(g.wts_conn, "disaggregated=(role=leader)"));
        testutil_check(session->checkpoint(session, NULL));

        /* Verify that this step-up checkpoint persisted the correct KEK. */
        disagg_key_validate_after_checkpoint(session);
    }
    wt_wrap_close_session(session);
    /* After every switch, verify the contents of each table */
    wts_verify_mirrors(g.wts_conn, NULL, NULL);
}
