#!/usr/bin/env python3
#
# Public Domain 2014-present MongoDB, Inc.
# Public Domain 2008-2014 WiredTiger, Inc.
#
# This is free and unencumbered software released into the public domain.
#
# Anyone is free to copy, modify, publish, use, compile, sell, or
# distribute this software, either in source code form or as a compiled
# binary, for any purpose, commercial or non-commercial, and by any
# means.
#
# In jurisdictions that recognize copyright laws, the author or authors
# of this software dedicate any and all copyright interest in the
# software to the public domain. We make this dedication for the benefit
# of the public at large and to the detriment of our heirs and
# successors. We intend this dedication to be an overt act of
# relinquishment in perpetuity of all present and future rights to this
# software under copyright law.
#
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND,
# EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF
# MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT.
# IN NO EVENT SHALL THE AUTHORS BE LIABLE FOR ANY CLAIM, DAMAGES OR
# OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE,
# ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR
# OTHER DEALINGS IN THE SOFTWARE.
#
# test_layered_cursor_stress.py
#
# Seed-driven stress test for layered cursors.
#
# Reference comparison: per connection (leader and follower), one session holds a plain reference table (asc)
# and the layered table under test (dsc). Every write is mirrored to both; every read is run on
# both cursors and the (error code, key, value) compared. The plain reference is real WiredTiger,
# so it is a correct reference for read_timestamps / isolation / prepare with no modeling.
#
# The seed set is fixed, and the test is single threaded, so a run is deterministic and a failure
# repeats on re-run. Every chosen event is appended to a per-seed trace file. run.py -S (or -R)
# selects one seed instead.
#
# Prepared transactions and role changes (the prepare_* profiles):
#
# A second session per connection prepares inserts, updates and removes of one to four keys in both
# tables, then commits or rolls them back. The reader keeps its cursor and transaction across the
# prepare conflicts, which are compared like any other result. Prepares happen on the leader, on the
# follower, and on the leader after the step-down timestamp is set. A handoff swaps the roles using
# the asynchronous step-down sequence: checkpoint at the step-down timestamp, have the follower
# adopt it, finish every transaction, reset every cursor, demote the leader, promote the follower.
#
# One permitted difference: the first next/prev after a search, a write, a transaction begin or
# commit, or a change of direction can conflict on a prepared key the reference does not reach. The
# test retries it, resolving the prepared transaction if needed, and the retry must return the
# reference's result.
# FIXME-WT-17825: remove this allowance once such steps return the visible key.
#
# Not generated:
# - Any transaction open across a role change: the role-change contract forbids it.
# - A checkpoint that includes a prepared update.
# - Autocommit or read-committed reads while a prepare is outstanding, and a prepare or its
#   resolution while the reader uses either: the two cursors share the session's snapshot but
#   refresh it at different times, so one of them could miss the change.
#
# FIXME-WT-18422: Prepared transactions that span setting the step-down timestamp are not generated.

# FIXME-WT-17838: things left unimplemented for this test:
#
# - The most important would be a separate configuration that runs the test with a random seed and
#   configuration, extending coverage with every run. Since the test is completely deterministic,
#   every failure is easily reproducible, so after finding a new issue we can introduce a new fixed
#   configuration, as we usually do with test/format.
# - The second most important would be to run the bulk scenarios through a separate cursor in a
#   separate session and transaction, so the inserts/removes arrive like writes from another thread
#   (a production-like concurrent follower writer). For the asc-vs-dsc comparison to stay valid the
#   two tested cursors must always share one snapshot, so this first needs the no-txn (autocommit
#   read-committed) read ops disabled -- otherwise asc and dsc refresh at different points.
#   Especially interesting under the read-committed and read-uncommitted isolation levels.
# - Two modes for the eviction scenario: not only evict everything right after the checkpoint, but
#   also do partial evictions of 20/40/60/80/100% with a cursor open, so we remove only the ingest
#   entries that are permitted to be removed.
#
# The next points are more about extending the coverage of individual operations:
#  - Test tombstone-prefixed values (to cover __wt_clayered_deleted encode/decode).
#  - Add operations with overwrite on/off.
#  - Add setting bounds to cursors.
#
# FIXME-WT-18209: extend this test to cover async step-down, subsuming the randomized coverage in
# test_layered_async_stepdown02.

import collections, math, os, random
from dataclasses import dataclass, field
from enum import Enum
import wiredtiger, wttest
from helper_disagg import disagg_test_class, gen_disagg_storages
from wtscenario import make_scenarios

class Txn(Enum):
    # The generator's current transaction context; the value is the isolation= string where one
    # applies. READ_TIMESTAMP is an as-of-past read; write_allowed() says which contexts permit writes.
    NO = 'no'                              # autocommit -- no explicit transaction
    SNAPSHOT = 'snapshot'                  # read-write snapshot transaction
    READ_COMMITTED = 'read-committed'      # read-only
    READ_UNCOMMITTED = 'read-uncommitted'  # read-only
    READ_TIMESTAMP = 'read-timestamp'      # snapshot isolation + an as-of-past read; read-only

def write_allowed(txn):
    return txn in (Txn.NO, Txn.SNAPSHOT)

def is_prepare_conflict(e):
    return wiredtiger.wiredtiger_strerror(wiredtiger.WT_PREPARE_CONFLICT) in str(e)

# The default Weights() below are a balanced starting point; the tuned per-theme mixes live in
# WORKLOAD_PROFILES and are what the suite actually runs.
# FIXME-WT-18563: there is no modify op; add one, including modify on a just-removed slot.

@dataclass(frozen=True)
class TxnModeWeights:
    # op_txn_begin sub-weights: which flavor to begin (snapshot is read-write; the rest read-only,
    # read_timestamp = an as-of-past read), and how to end an open txn (commit vs rollback).
    snapshot: float = 72
    read_committed: float = 16
    read_uncommitted: float = 12
    read_timestamp: float = 30
    commit: float = 90
    rollback: float = 10

@dataclass(frozen=True)
class SearchKeyWeights:
    # op_search / op_search_near pick an existing key, or a missing one (absent from py_table -- often
    # a removed key, exercising tombstones and the search_near neighbor logic).
    existing: float = 50
    missing: float = 50

@dataclass(frozen=True)
class RemoveKeyWeights:
    # op_remove picks an existing key (a real delete that mutates state) or a missing one (layered and
    # reference must return the same not-found result -- removing an absent/tombstoned key).
    existing: float = 80
    missing: float = 20

@dataclass(frozen=True)
class BulkRemoveWeights:
    # scen_bulk_remove deletes a contiguous 40/80/100% range either by per-key remove or range truncate.
    # FIXME-WT-18839: a positioned follower cursor can return a key that a range truncate through another
    # cursor in the same transaction deleted. Disabled (weight 0) until fixed; raise it then.
    remove: float = 100
    truncate: float = 0

@dataclass(frozen=True)
class PrepareWeights:
    # scen_prepare writes 1..max_keys keys, each a live key (updated or removed) or an absent one
    # (inserted); scen_prepare_resolve then commits or rolls the prepared transaction back.
    max_keys: int = 4
    live: float = 65
    absent: float = 35
    update: float = 50
    remove: float = 50
    commit: float = 55
    rollback: float = 45

@dataclass(frozen=True)
class Weights:
    # Relative weights: an op's probability is its weight / the sum of the legal weights at the step.
    # Position-holding ops (reads + positional writes) carry the big weights so chains stay long and
    # the cursor is usually positioned -- the heart of the test. Weights may be fractional, so a long
    # run can make a rare op (evict / advance_checkpoint) sub-1% (e.g. 0.1) without inflating the rest.
    next: float = 40
    prev: float = 40
    search: float = 12
    search_near: float = 10
    pos_update: float = 14
    pos_remove: float = 8
    put: float = 6
    remove: float = 2
    reset: float = 2
    full_scan: float = 4
    bulk_insert: float = 4
    bulk_remove: float = 2
    advance_checkpoint: float = 6
    evict: float = 6
    txn_begin: float = 8
    prepare: float = 0            # prepare a transaction on every node
    prepare_resolve: float = 0    # commit or roll back the prepared transaction
    step_down: float = 0          # set the step-down timestamp on the leader
    handoff: float = 0            # conclude the step-down and swap the leader and follower
    bulk_insert_frac: float = 0.1 # fraction of the pool each scen_bulk_insert batch covers
    txn_mode: TxnModeWeights = field(default_factory=TxnModeWeights)
    search_key: SearchKeyWeights = field(default_factory=SearchKeyWeights)
    remove_key: RemoveKeyWeights = field(default_factory=RemoveKeyWeights)
    bulk_remove_mode: BulkRemoveWeights = field(default_factory=BulkRemoveWeights)
    prepare_mode: PrepareWeights = field(default_factory=PrepareWeights)

@dataclass(frozen=True)
class Op:
    fn: object                    # the op method, called as fn(nodes, rnd, trace); the dispatch identity
    weight: float                   # relative frequency among the legal ops at each step
    needs_position: bool = False  # cursor must be positioned (positional writes)
    is_write: bool = False        # a logical write (illegal in a read-only transaction)
    no_txn: bool = True           # legal with no open txn (autocommit)
    in_txn: bool = True           # legal inside an open txn
    reads: bool = False           # a read (an autocommit read when no txn is open)
    uses_reader: bool = True      # uses the reader's cursors or transaction, ending any walk
    when: object = None           # extra legality rule: a method returning True when legal

@dataclass
class Prepared:
    # The outstanding prepared transaction, identical on every node.
    ts: int
    prepared_id: int
    ops: list                     # sorted (key, 'insert' | 'update' | 'remove', value or None)

    def keys(self):
        return {k for k, _, _ in self.ops}

class EventTrace:
    # Append-only, flushed-per-line record of every chosen event for a seed.
    def __init__(self, path, header):
        self.path = path
        self._f = open(path, 'w')
        self._n = 0
        self._tail = collections.deque(maxlen=40)   # recent events, for failure messages
        self._f.write('# %s\n' % header)
        self._f.flush()

    def log(self, event):
        line = '%d: %s' % (self._n, event)
        self._f.write(line + '\n')
        self._f.flush()
        self._tail.append(line)
        self._n += 1

    def tail(self):
        return '\n'.join(self._tail)

    def close(self):
        self._f.close()

class Node:
    # One connection's view: a layered table (dsc) and a plain reference table (asc), one cursor each
    # in one session, used for both reads and writes. Sharing the cursor keeps layered and reference
    # in lockstep and leaves the cursor positioned after a write (toward long-lived positioned chains).
    def __init__(self, conn, session, dsc_uri, asc_uri, label, role):
        self.label = label   # the connection's name in traces
        self.role = role     # 'leader' or 'follower'; a handoff swaps them
        self.conn = conn
        self.session = session
        self.dsc_uri = dsc_uri
        self.asc_uri = asc_uri
        self.dsc_c = session.open_cursor(dsc_uri)
        self.asc_c = session.open_cursor(asc_uri)
        # FIXME-WT-17838: Teach cursors to reopen in a different overwrite mode so this separate
        # remove cursor pair is no longer needed.
        self.dsc_remove_c = session.open_cursor(dsc_uri, None, 'overwrite=false')
        self.asc_remove_c = session.open_cursor(asc_uri, None, 'overwrite=false')
        # The session that prepares the transactions the reader runs into.
        self.prep_session = conn.open_session('')
        self.prep_dsc_c = self.prep_session.open_cursor(dsc_uri, None, 'overwrite=false')
        self.prep_asc_c = self.prep_session.open_cursor(asc_uri, None, 'overwrite=false')
        self.prep_open = False   # the prepare session has a transaction running

    def reset_all(self):
        self.dsc_c.reset()
        self.asc_c.reset()

    def reset_for_role_change(self):
        # A role change requires that no cursor is positioned.
        for c in (self.dsc_c, self.asc_c, self.dsc_remove_c, self.asc_remove_c, self.prep_dsc_c,
                  self.prep_asc_c):
            c.reset()

    def close(self):
        self.dsc_c.close()
        self.asc_c.close()
        self.dsc_remove_c.close()
        self.asc_remove_c.close()
        if self.prep_open:
            self.prep_session.rollback_transaction()
        self.prep_session.close()

class State:
    # The model the generator reasons about, never the reference -- it only drives op generation.
    # Connection-global fields (timestamps, coverage counters) persist across sequences in a
    # multi-seed run; new_sequence() resets the per-sequence fields for each fresh set of tables.
    def __init__(self):
        self.ts = 0              # monotonic commit/stable timestamp
        self.wseq = 0            # monotonic write counter, for unique values
        self.oldest_ts = 0       # current oldest_timestamp; floor for legal read_timestamps
        self.last_advance_checkpoint_ts = 0  # stable at the previous advance_checkpoint; oldest lags to here
        self.prepared_id = 0     # the last prepared_id used
        self.cov = collections.Counter()  # prepare coverage (assert_prepare_coverage)
        self.n_positional = 0    # positional update/remove ops applied (long-lived-chain guard)
        self.n_read_ts = 0       # as-of-past read transactions opened (read_timestamp guard)
        self.n_iso_rc = 0        # read-committed transactions opened (isolation guard)
        self.n_iso_ru = 0        # read-uncommitted transactions opened (isolation guard)
        self.n_full_scan = 0     # full-table cross-checks run (scen_full_scan guard)
        self.n_bulk_insert = 0   # bulk-insert batches applied (scen_bulk_insert guard)
        self.n_bulk_remove = 0   # bulk-remove/truncate batches applied (scen_bulk_remove guard)
        # Chain-length + fill/empty instrumentation (connection-global, across all seeds).
        self.chain_total = 0     # sum of completed positioned-run lengths
        self.chain_count = 0     # number of completed positioned runs
        self.n_reached_full = 0         # times py_table rose to hold every pool key
        self.n_reached_empty = 0        # times py_table transitioned to empty
        self.max_n = 0                  # DIAGNOSTIC: largest py_table size seen
        self.n_advance = 0; self.n_evict = 0   # DIAGNOSTIC
        self.op_counts = {}             # DIAGNOSTIC: per-op fire counts (workload diversity)
        self.new_sequence()

    def new_sequence(self):
        self.chain_run = 0             # current run of consecutive positioned ops
        self.py_table = {}             # logical key->value, for op generation only
        self.prev_full = False         # py_table was full on the previous op (rising-edge detection)
        self.prev_empty = True         # py_table was empty on the previous op (starts empty, not counted)
        self.cur_pos = None            # key both cursor pairs are positioned on (None = unpositioned)
        self.txn = Txn.NO              # current transaction context (NO = autocommit)
        self.txn_wrote = False         # the open txn has performed at least one write
        self.txn_read_ts = None        # the as-of timestamp when txn is READ_TIMESTAMP, else None
        self.py_table_snapshot = None  # py_table as of begin, restored on rollback
        self.txn_conflict_keys = set() # keys a prepared commit wrote while the txn was open
        self.prep = None               # the outstanding Prepared transaction, if any
        self.step_down_ts = None       # the step-down timestamp while it is set
        self.walk = None               # 'next'/'prev'; 'reposition' after a txn change
        self.blocked_on = None         # prepared_id the walk last conflicted on, while blocked

# A diverse, comprehensive set of workload profiles, each a balanced (no single-op-dominated) mix
# tilted toward one merge sub-area. Each runs quick (tens of seconds) over a few seeds; together they
# cover the iterate-merge, point-lookup-merge, positioned-write, transaction/as-of-past, big-delete,
# and stable-drain paths. Every profile reaches a full pool, empties it, and reads a real fraction
# from stable (asserted by assert_workload_coverage).
WORKLOAD_PROFILES = {
    'mixed': dict(n_keys=55, n_ops=22000, seeds=3, weights=Weights(
        next=18, prev=18, search=16, search_near=14, pos_update=10, pos_remove=4, put=4, remove=2,
        reset=1, full_scan=0.5, advance_checkpoint=1.6, evict=2.2, bulk_insert=1.2, bulk_remove=0.4,
        txn_begin=4, bulk_insert_frac=0.4, search_key=SearchKeyWeights(existing=80, missing=20),
        txn_mode=TxnModeWeights(read_timestamp=40))),
    'iterate': dict(n_keys=55, n_ops=16000, seeds=3, weights=Weights(
        next=35, prev=35, search=12, search_near=10, pos_update=8, pos_remove=3, put=3, remove=1.5,
        reset=0.5, full_scan=0.4, advance_checkpoint=5.0, evict=5.0, bulk_insert=1.0, bulk_remove=0.4,
        txn_begin=3, bulk_insert_frac=0.4, search_key=SearchKeyWeights(existing=85, missing=15))),
    'lookup': dict(n_keys=55, n_ops=20000, seeds=3, weights=Weights(
        next=15, prev=15, search=31, search_near=22, pos_update=9, pos_remove=3, put=3, remove=2,
        reset=0.5, full_scan=0.4, advance_checkpoint=2.0, evict=2.5, bulk_insert=1.5, bulk_remove=0.4,
        txn_begin=3, bulk_insert_frac=0.4, search_key=SearchKeyWeights(existing=55, missing=45))),
    'write_churn': dict(n_keys=55, n_ops=14000, seeds=3, weights=Weights(
        next=11, prev=11, search=10, search_near=7, pos_update=24, pos_remove=14, put=13, remove=9,
        reset=0.5, full_scan=0.4, advance_checkpoint=3.5, evict=5.0, bulk_insert=2.0, bulk_remove=0.6,
        txn_begin=3, bulk_insert_frac=0.4, search_key=SearchKeyWeights(existing=70, missing=30),
        remove_key=RemoveKeyWeights(existing=70, missing=30))),
    'txn': dict(n_keys=55, n_ops=20000, seeds=3, weights=Weights(
        next=18, prev=18, search=16, search_near=10, pos_update=10, pos_remove=4, put=4, remove=2,
        reset=0.5, full_scan=0.4, advance_checkpoint=1.5, evict=3.5, bulk_insert=1.5, bulk_remove=0.4,
        txn_begin=18, bulk_insert_frac=0.4, search_key=SearchKeyWeights(existing=80, missing=20),
        txn_mode=TxnModeWeights(snapshot=40, read_committed=25, read_uncommitted=25, read_timestamp=90))),
    'bulk_swing': dict(n_keys=55, n_ops=6000, seeds=3, weights=Weights(
        next=18, prev=18, search=16, search_near=10, pos_update=8, pos_remove=4, put=4, remove=2,
        reset=0.5, full_scan=0.5, advance_checkpoint=15.0, evict=18.0, bulk_insert=5, bulk_remove=2.5,
        txn_begin=3, bulk_insert_frac=0.5, search_key=SearchKeyWeights(existing=80, missing=20))),
    'merge_drain': dict(n_keys=55, n_ops=14000, seeds=3, weights=Weights(
        next=20, prev=20, search=18, search_near=12, pos_update=6, pos_remove=2, put=2, remove=1,
        reset=0.4, full_scan=0.4, advance_checkpoint=4.0, evict=6.0, bulk_insert=2.0, bulk_remove=0.4,
        txn_begin=3, bulk_insert_frac=0.4, search_key=SearchKeyWeights(existing=85, missing=15))),
}

# Prepared transactions and handoffs, with step-down write mirroring on and off.
PREPARE_WEIGHTS = Weights(
    next=24, prev=24, search=12, search_near=8, pos_update=7, pos_remove=3, put=4, remove=2,
    reset=1, full_scan=0.6, advance_checkpoint=2.0, evict=2.5, bulk_insert=1.2, bulk_remove=0.4,
    txn_begin=5, prepare=3, prepare_resolve=1.2, step_down=0.25, handoff=0.6, bulk_insert_frac=0.4,
    search_key=SearchKeyWeights(existing=80, missing=20),
    txn_mode=TxnModeWeights(read_timestamp=60))
WORKLOAD_PROFILES['prepare_mirrored'] = dict(
    n_keys=40, n_ops=12000, seeds=3, mirroring=True, weights=PREPARE_WEIGHTS)
WORKLOAD_PROFILES['prepare_unmirrored'] = dict(
    n_keys=40, n_ops=12000, seeds=3, mirroring=False, weights=PREPARE_WEIGHTS)

# What every prepare profile must exercise across its seeds (assert_prepare_coverage).
REQUIRED_PREPARE_COVERAGE = (
    'prepare_multi_key', 'prepare_insert', 'prepare_live_key', 'prepare_in_step_down',
    'prepare_commit', 'prepare_rollback', 'conflict_leader', 'conflict_follower',
    'conflict_leader_step_down', 'repeat_conflict', 'continue_resolved')

# One connection with its reader session. setup_connections keeps the leader first.
Member = collections.namedtuple('Member', 'label conn session')

@disagg_test_class
class test_layered_cursor_stress(wttest.WiredTigerTestCase):
    conn_base_config = ',create,cache_size=1GB,statistics=(all),'

    disagg_storages = gen_disagg_storages(disagg_only=True)
    profiles = [(name, dict(profile=name)) for name in WORKLOAD_PROFILES]
    scenarios = make_scenarios(disagg_storages, profiles)

    def _prepare_profile(self):
        return 'mirroring' in WORKLOAD_PROFILES[self.profile]

    def _conn_config(self, role):
        # The prepare profiles use precise checkpoints, as the async step-down tests do, and choose
        # step-down write mirroring, a connection setting.
        if not self._prepare_profile():
            return self.extensionsConfig() + self.conn_base_config + \
                'disaggregated=(role="%s")' % role
        mirroring = str(WORKLOAD_PROFILES[self.profile]['mirroring']).lower()
        return self.extensionsConfig() + self.conn_base_config + 'precise_checkpoint=true,' + \
            'disaggregated=(role="%s",stepdown_write_mirroring=%s)' % (role, mirroring)

    def conn_config(self):
        return self._conn_config('leader')

    # --- cluster setup ---------------------------------------------------

    def setup_connections(self, weights, n_keys=90):
        self.conn_follow = self.wiredtiger_open('follower', self._conn_config('follower'))
        self.session_follow = self.conn_follow.open_session('')
        self.cluster = [Member('A', self.conn, self.session),
                        Member('B', self.conn_follow, self.session_follow)]  # a handoff swaps them
        self.past_follower_reads = (0, 0)     # see follower_read_split
        self.state = State()
        self.weights = weights
        # Candidate keys spread by 10 so search_near targets fall between them.
        self.pool = list(range(100, 100 + n_keys * 10, 10))
        self.ops = self._build_ops(weights)   # the workload table (Op rows -> op methods)

        # Advancing to an unchanged checkpoint logs an expected WARNING.
        self.ignoreStdoutPattern('Picking up the same checkpoint again')

    def _build_ops(self, weights):
        # One Op row per op, pairing the op method (the dispatch identity) with its legality tags and
        # the weight copied from the Weights field it belongs to, so run_op samples plain rows.

        # Scenarios are ops that don't logically match to any cursor operation.
        return [
            Op(self.op_next,        weights.next,       reads=True),
            Op(self.op_prev,        weights.prev,       reads=True),
            Op(self.op_search,      weights.search,     reads=True),
            # FIXME-WT-17825: while a key is prepared, a layered search_near can conflict on a
            # prepared neighbor although the table holds a visible exact match.
            Op(self.op_search_near, weights.search_near, reads=True, when=self._no_prepare),
            Op(self.op_pos_update,  weights.pos_update, needs_position=True, is_write=True),
            Op(self.op_pos_remove,  weights.pos_remove, needs_position=True, is_write=True),
            Op(self.op_put,         weights.put,        is_write=True),
            Op(self.op_remove,      weights.remove,     is_write=True),
            Op(self.op_reset,       weights.reset),
            Op(self.scen_full_scan, weights.full_scan,  reads=True),
            Op(self.scen_bulk_insert, weights.bulk_insert, is_write=True),
            Op(self.scen_bulk_remove, weights.bulk_remove, is_write=True),
            # Stable must not pass the step-down timestamp, so only the handoff checkpoints then.
            Op(self.scen_advance_checkpoint, weights.advance_checkpoint, in_txn=False,
               when=self._no_step_down),
            Op(self.scen_evict,     weights.evict,      in_txn=False, when=self._no_step_down),
            Op(self.op_txn_begin,   weights.txn_begin),
            Op(self.scen_prepare,   weights.prepare,    uses_reader=False, when=self._can_prepare),
            Op(self.scen_prepare_resolve, weights.prepare_resolve, uses_reader=False,
               when=self._can_resolve),
            Op(self.scen_step_down, weights.step_down,  in_txn=False, uses_reader=False,
               when=self._can_step_down),
            Op(self.scen_handoff,   weights.handoff,    in_txn=False, when=self._can_hand_off),
        ]

    # Legality rules of the prepare and step-down ops.

    def _no_prepare(self):
        return self.state.prep is None

    def _no_step_down(self):
        return self.state.step_down_ts is None

    def _reader_shares_snapshot(self):
        # The two reader cursors see the same snapshot (see the file header).
        return self.state.txn in (Txn.SNAPSHOT, Txn.READ_TIMESTAMP, Txn.READ_UNCOMMITTED)

    def _can_prepare(self):
        # The prepared keys could conflict with writes the reader's transaction already made.
        return self._no_prepare() and not self.state.txn_wrote and self._reader_shares_snapshot()

    def _can_resolve(self):
        return self.state.prep is not None and self._reader_shares_snapshot()

    def _can_step_down(self):
        return self._no_step_down() and self._no_prepare()

    def _can_hand_off(self):
        return self.state.step_down_ts is not None and self._no_prepare()

    def make_nodes(self, tag):
        # The layered table must share a name across connections so the follower picks up
        # the leader's checkpoint; the plain reference tables are independent per connection.
        dsc = 'layered:lcs_dsc_%s' % tag
        asc = 'table:lcs_asc_%s' % tag
        cfg = 'key_format=i,value_format=S'
        for m in self.cluster:
            m.session.create(dsc, cfg)
            m.session.create(asc, cfg)
        self.state.new_sequence()
        return [Node(m.conn, m.session, dsc, asc, m.label, role)
                for m, role in zip(self.cluster, ('leader', 'follower'))]

    # --- write protocol --------------------------------------------------

    def new_value(self, key):
        self.state.wseq += 1
        return 'v%d.%d' % (key, self.state.wseq)

    def blocked_keys(self):
        # Keys a write must avoid: those the prepared transaction holds and, in a snapshot
        # transaction, those a prepared transaction committed after it began (a write conflict).
        blocked = self.state.prep.keys() if self.state.prep is not None else set()
        if self.state.txn is Txn.SNAPSHOT:
            blocked |= self.state.txn_conflict_keys
        return blocked

    def _txn_scope(self, nodes, do_node):
        # The txn wrapper shared by writes: run do_node(n) per node inside the open txn (joining it),
        # else wrap each node's work in its own timestamped txn (layered = ordered write timestamps).
        if self.state.txn is not Txn.NO:
            for n in nodes:
                do_node(n)
            self.state.txn_wrote = True
        else:
            self.state.ts += 1
            for n in nodes:
                n.session.begin_transaction()
                do_node(n)
                n.session.commit_transaction('commit_timestamp=' + self.timestamp_str(self.state.ts))

    def _write_txn(self, nodes, do, label):
        notfound = False
        def step(n):
            nonlocal notfound
            ret_dsc = do(n.dsc_c); ret_asc = do(n.asc_c)
            self.assertEqual(ret_dsc, ret_asc, '%s result differs layered=%r reference=%r (trace %s)'
                             % (label, ret_dsc, ret_asc, self.trace.path))
            if ret_dsc == wiredtiger.WT_NOTFOUND:
                notfound = True
        self._txn_scope(nodes, step)
        return notfound

    def _remove_txn(self, nodes, do, label):
        notfound = False

        def step(n):
            nonlocal notfound
            ret_dsc = do(n.dsc_remove_c)
            ret_asc = do(n.asc_remove_c)
            self.assertEqual(ret_dsc, ret_asc, '%s result differs layered=%r reference=%r (trace %s)'
                             % (label, ret_dsc, ret_asc, self.trace.path))
            if ret_dsc == wiredtiger.WT_NOTFOUND:
                notfound = True

        self._txn_scope(nodes, step)
        return notfound

    def _positional(self, nodes, do, label):
        # Positional update/remove off the cursor's held position; clear cur_pos if the write missed.
        # Returns True if the write hit (so the caller can update the model only on success).
        notfound = self._write_txn(nodes, do, label)
        if notfound:
            self.state.cur_pos = None
        self.state.n_positional += 1
        return not notfound

    def commit_txn(self, nodes):
        # A txn that wrote needs a commit_timestamp (layered = ordered write timestamps).
        commit_cfg = ''
        if self.state.txn_wrote:
            self.state.ts += 1
            commit_cfg = 'commit_timestamp=' + self.timestamp_str(self.state.ts)
        for n in nodes:
            n.session.commit_transaction(commit_cfg)
        self._reset_txn_state()

    def rollback_txn(self, nodes):
        for n in nodes:
            n.session.rollback_transaction()
        self.state.py_table = self.state.py_table_snapshot   # undo the txn's logical writes
        self.state.cur_pos = None                            # rollback resets the session's cursors
        self.state.walk = None
        self._reset_txn_state()

    def _reset_txn_state(self):
        self.state.txn = Txn.NO
        self.state.txn_wrote = False
        self.state.txn_read_ts = None
        self.state.py_table_snapshot = None
        self.state.txn_conflict_keys = set()

    def advance_checkpoint(self):
        # Fold the leader's stable into the follower via a new checkpoint. Stable stays below an
        # outstanding prepare, so the checkpoint never includes a prepared update.
        stable = self.state.ts if self.state.prep is None else self.state.prep.ts - 1
        if stable == 0:
            return
        leader, follower = self.cluster
        oldest = max(1, self.state.last_advance_checkpoint_ts)
        leader.conn.set_timestamp('oldest_timestamp=%s,stable_timestamp=%s'
                                  % (self.timestamp_str(oldest), self.timestamp_str(stable)))
        self.state.oldest_ts = oldest
        self.state.last_advance_checkpoint_ts = stable
        leader.session.checkpoint()
        self.disagg_advance_checkpoint(follower.conn, leader.conn)

    def force_evict(self, node):
        # Force-evict the follower's ingest leaf so checkpointed keys fall through to stable on later
        # reads: reconciliation drops entries below the prune timestamp (already in stable) and keeps
        # fresher ones. This is the production lifecycle that drives the follower to read from stable.
        # Searching a prepared key would conflict, so those are skipped.
        prepared = self.state.prep.keys() if self.state.prep is not None else set()
        ingest_uri = 'file:' + node.dsc_uri[len('layered:'):] + '.wt_ingest'
        evict_cursor = node.session.open_cursor(ingest_uri, None, 'debug=(release_evict)')
        try:
            for key in list(self.state.py_table):
                if key in prepared:
                    continue
                evict_cursor.set_key(key)
                if evict_cursor.search() == 0:
                    evict_cursor.reset()
        finally:
            evict_cursor.close()

    # --- read application + comparison -----------------------------------

    def _op_result(self, cursor, do):
        # (ret, key, value) of one cursor op; a prepare conflict is a result like any other.
        try:
            ret = do(cursor)
        except wiredtiger.WiredTigerError as e:
            if not is_prepare_conflict(e):
                raise
            return (wiredtiger.WT_PREPARE_CONFLICT, None, None)
        if ret == wiredtiger.WT_NOTFOUND:
            return (ret, None, None)
        return (0, cursor.get_key(), cursor.get_value())

    def _read(self, nodes, trace, do, direction=None):
        # The per-op check: run do(cursor) on the layered then reference cursor of both nodes and
        # compare (ret, key, value), then track cur_pos for a later positional write. direction is
        # 'next' or 'prev' for a step of a walk.
        starts_walk = self._starts_walk(direction)
        traced = self.state.prep is not None
        results = []
        for n in nodes:
            ret_dsc = self._op_result(n.dsc_c, do)
            ret_asc = self._op_result(n.asc_c, do)
            if ret_dsc != ret_asc:
                only_layered_conflicts = self.state.prep is not None and \
                    ret_dsc[0] == wiredtiger.WT_PREPARE_CONFLICT and \
                    ret_asc[0] != wiredtiger.WT_PREPARE_CONFLICT
                if not (starts_walk and only_layered_conflicts):
                    self.report_mismatch(n, ret_dsc, ret_asc, trace, 'read result differs')
                ret_dsc = self._retry_until_resolved(n, nodes, trace, do, ret_asc)
            if ret_dsc[0] == wiredtiger.WT_PREPARE_CONFLICT:
                self.state.cov['conflict_' + self._conflict_site(n)] += 1
            ret, key, _ = ret_dsc
            self.state.cur_pos = key if ret == 0 else None
            results.append('%s:%s' % (n.label, self._describe(ret_dsc)))
        if direction is not None:
            self._track_walk(direction, ret)
        if traced:
            trace.log('  -> %s' % ' '.join(results))

    def _starts_walk(self, direction):
        # A next/prev from a positioned cursor that does not continue the current walk, the step the
        # file header permits an extra conflict on. A blocked walk is positioned with no cur_pos.
        s = self.state
        return direction is not None and s.walk != direction and \
            (s.cur_pos is not None or s.walk is not None)

    def _retry_until_resolved(self, n, nodes, trace, do, expected):
        # The permitted difference: retry on the layered cursor and, if it still conflicts, resolve
        # the prepared transaction and retry again. The reference stepped over no prepared key, so
        # the result must be the reference's either way.
        trace.log('  %s: permitted conflict, retrying' % n.label)
        self.state.cov['permitted_conflict'] += 1
        ret = self._op_result(n.dsc_c, do)
        if ret[0] == wiredtiger.WT_PREPARE_CONFLICT:
            self.scen_prepare_resolve(nodes, self.rnd, trace)
            ret = self._op_result(n.dsc_c, do)
            self.state.cov['continue_resolved'] += ret[0] == 0
        if ret != expected:
            self.report_mismatch(n, ret, expected, trace, 'retry after a permitted conflict')
        return ret

    def _track_walk(self, direction, ret):
        # Remember the walk, counting conflicts that repeat on it and steps that continue it after
        # the prepared transaction it was blocked on resolved.
        s = self.state
        continuing = s.walk == direction and s.blocked_on is not None
        if ret == wiredtiger.WT_PREPARE_CONFLICT:
            s.cov['repeat_conflict'] += continuing
            s.blocked_on = s.prep.prepared_id
        else:
            resolved = s.prep is None or s.prep.prepared_id != s.blocked_on
            s.cov['continue_resolved'] += continuing and resolved
            s.blocked_on = None
        s.walk = None if ret == wiredtiger.WT_NOTFOUND else direction

    def _conflict_site(self, n):
        # Which node conflicted, and for the leader whether the step-down timestamp was set.
        if n.role == 'follower':
            return 'follower'
        return 'leader' if self.state.step_down_ts is None else 'leader_step_down'

    @staticmethod
    def _describe(ret):
        # A read result for the trace: the key, 'conflict' or 'notfound'.
        if ret[0] == 0:
            return str(ret[1])
        return 'conflict' if ret[0] == wiredtiger.WT_PREPARE_CONFLICT else 'notfound'

    def _search_near_ceiling(self, cursor, key, exact_expected):
        # Canonicalize search_near to the CEILING (smallest key >= key); if it lands below key, step to
        # the next. For an absent key the layered and plain cursors deterministically prefer OPPOSITE
        # neighbors (layered floor, plain ceiling) -- both contract-legal -- so the ceiling step makes
        # them comparable. When the key is present it must be found exactly: assert cmp == 0 so the
        # ceiling step can't paper over a layered cursor that skipped a live exact match.
        cursor.set_key(key)
        cmp = cursor.search_near()
        if cmp == wiredtiger.WT_NOTFOUND:
            return wiredtiger.WT_NOTFOUND
        if exact_expected:
            self.assertEqual(cmp, 0, 'search_near missed an existing key %r (cmp=%d, trace %s)'
                             % (key, cmp, self.trace.path))
            return 0
        return cursor.next() if cmp < 0 else 0

    def report_mismatch(self, node, ret_dsc, ret_asc, trace, reason):
        # The failing op is the last line written to the trace file.
        self.fail('\n'.join([
            'layered-vs-reference mismatch on %s node: %s' % (node.role, reason),
            'layered:   %r' % (ret_dsc,),
            'reference: %r' % (ret_asc,),
            'trace file: %s' % trace.path,
            'last events:\n%s' % trace.tail()]))

    def pick_key(self, rnd, w, exclude=()):
        # Existing key vs missing key, weighted by the given existing/missing config.
        live = [k for k in self.state.py_table if k not in exclude]
        if live and rnd.choices((True, False), weights=(w.existing, w.missing))[0]:
            return rnd.choice(live)

        # pool step is 10, so if every pool key is live, pool_key + 5 is guaranteed absent.
        absent = [k for k in self.pool if k not in self.state.py_table and k not in exclude]
        return rnd.choice(absent) if absent else rnd.choice(self.pool) + 5

    # --- verification ----------------------------------------------------

    def _scan_cursor(self, cursor):
        # A prepare conflict ends the scan and is part of its result.
        cursor.reset()
        out = []
        while True:
            ret = self._op_result(cursor, lambda c: c.next())
            if ret[0] == wiredtiger.WT_NOTFOUND:
                return out
            if ret[0] == wiredtiger.WT_PREPARE_CONFLICT:
                cursor.reset()
                return out + ['WT_PREPARE_CONFLICT']
            out.append(ret[1:])

    def full_scan(self, nodes, trace):
        # Whole-table cross-check: each node's layered scan == its reference, and leader == follower.
        per_node = []
        for n in nodes:
            dsc = self._scan_cursor(n.dsc_c)
            asc = self._scan_cursor(n.asc_c)
            if dsc != asc:
                self.fail('full-scan layered != reference on %s (trace %s)\nlayered=%r\nref=%r\n'
                          'last events:\n%s' % (n.role, trace.path, dsc, asc, trace.tail()))
            per_node.append(dsc)

        # full_scan also cross-checks the leader and follower layered views against each other.
        if per_node[0] != per_node[1]:
            self.fail('leader layered scan != follower layered scan (trace %s)' % trace.path)

    # --- operations -------------------------------------------------------
    # Each op is self-contained: it generates its own argument, traces itself, does the work, and
    # updates the model.

    def op_next(self, nodes, rnd, trace):
        trace.log('next')
        self._read(nodes, trace, lambda c: c.next(), 'next')

    def op_prev(self, nodes, rnd, trace):
        trace.log('prev')
        self._read(nodes, trace, lambda c: c.prev(), 'prev')

    def op_search(self, nodes, rnd, trace):
        key = self.pick_key(rnd, self.weights.search_key)
        trace.log('search %r' % key)
        self._read(nodes, trace, lambda c: (c.set_key(key), c.search())[1])

    def op_search_near(self, nodes, rnd, trace):
        key = self.pick_key(rnd, self.weights.search_key)
        # A present key must be found exactly -- but only when the read sees latest. In an as-of-past
        # txn py_table (latest) may include keys not visible at read_ts, so don't expect an exact match.
        # Nor for a key a prepared transaction committed after the open txn began.
        exact = key in self.state.py_table and self.state.txn_read_ts is None and \
            key not in self.state.txn_conflict_keys
        trace.log('search_near %r' % key)
        self._read(nodes, trace, lambda c: self._search_near_ceiling(c, key, exact))

    def op_reset(self, nodes, rnd, trace):
        trace.log('reset')
        for n in nodes:
            n.reset_all()
        self.state.cur_pos = None

    def op_put(self, nodes, rnd, trace):
        blocked = self.blocked_keys()
        key = rnd.choice([k for k in self.pool if k not in blocked])
        trace.log('put %r' % key)
        value = self.new_value(key)
        self._write_txn(nodes, lambda c: (c.set_key(key), c.set_value(value), c.insert())[-1], 'put')
        self.state.py_table[key] = value
        self.state.cur_pos = None

    def op_remove(self, nodes, rnd, trace):
        # Existing keys exercise the blind overwrite=true path; missing keys use overwrite=false
        # because they cannot satisfy the blind-remove caller contract.
        key = self.pick_key(rnd, self.weights.remove_key, self.blocked_keys())
        trace.log('remove %r' % key)
        remove = lambda c: (c.set_key(key), c.remove())[-1]
        if key in self.state.py_table:
            self._write_txn(nodes, remove, 'remove')
            self.state.py_table.pop(key, None)
            self.state.cur_pos = None
        else:
            self._remove_txn(nodes, remove, 'remove_missing')

    def op_pos_update(self, nodes, rnd, trace):
        # Positional write: keeps the cursor on cur_pos.
        key = self.state.cur_pos
        trace.log('pos_update %r' % key)
        value = self.new_value(key)
        if self._positional(nodes, lambda c: (c.set_value(value), c.update())[-1], 'pos_update'):
            self.state.py_table[key] = value   # only record the key if the update actually hit

    def op_pos_remove(self, nodes, rnd, trace):
        # The long-lived position can be stale, so it cannot satisfy the blind-remove guarantee.
        # Use the stable-aware remove cursors; the shared cursors stay positioned on the removed key.
        key = self.state.cur_pos
        if key not in self.state.py_table:
            return
        trace.log('pos_remove %r' % key)
        self._remove_txn(nodes, lambda c: (c.set_key(key), c.remove())[-1], 'pos_remove')
        self.state.py_table.pop(key, None)

    def op_txn_begin(self, nodes, rnd, trace):
        # No txn open -> begin one (flavor by the txn_mode weights); a txn open -> end it.
        txn_weights = self.weights.txn_mode

        # Close the txn if one is running
        if self.state.txn is not Txn.NO:
            if rnd.choices((True, False), weights=(txn_weights.commit, txn_weights.rollback))[0]:
                trace.log('commit')
                self.commit_txn(nodes)
            else:
                trace.log('rollback')
                self.rollback_txn(nodes)
            return

        # Only snapshot isolation is allowed while the step-down timestamp is set, and no
        # read-committed transaction runs while a prepare is outstanding (see the file header).
        stepping_down = self.state.step_down_ts is not None
        read_committed = 0 if stepping_down or self.state.prep is not None \
            else txn_weights.read_committed
        read_uncommitted = 0 if stepping_down else txn_weights.read_uncommitted
        mode = rnd.choices(
            [Txn.SNAPSHOT, Txn.READ_COMMITTED, Txn.READ_UNCOMMITTED, Txn.READ_TIMESTAMP],
            weights=[txn_weights.snapshot, read_committed, read_uncommitted,
                     txn_weights.read_timestamp],
            k=1)[0]

        # A read_timestamp just needs to be valid: in [oldest_ts, ts] with oldest_ts >= 1.
        read_ts = None
        if mode is Txn.READ_TIMESTAMP:
            if self.state.ts >= self.state.oldest_ts >= 1:
                read_ts = rnd.randint(self.state.oldest_ts, self.state.ts)
            else:
                mode = Txn.SNAPSHOT
        trace.log('txn_begin %r' % ((read_ts, mode.value),))

        # Build the config
        cfg_parts = []
        if mode in (Txn.READ_COMMITTED, Txn.READ_UNCOMMITTED):
            cfg_parts.append('isolation=' + mode.value)
        if read_ts is not None:
            cfg_parts.append('read_timestamp=' + self.timestamp_str(read_ts))
        for n in nodes:
            n.session.begin_transaction(','.join(cfg_parts))

        # Update state
        self.state.txn = mode
        self.state.txn_wrote = False
        self.state.txn_read_ts = read_ts
        self.state.py_table_snapshot = dict(self.state.py_table)

        # Coverage counters.
        if mode is Txn.READ_TIMESTAMP:
            self.state.n_read_ts += 1
        elif mode is Txn.READ_COMMITTED:
            self.state.n_iso_rc += 1
        elif mode is Txn.READ_UNCOMMITTED:
            self.state.n_iso_ru += 1

    def _checkpoint(self, nodes):
        # Release any pinned snapshot (reset cursors), advance the checkpoint, clear position.
        for n in nodes:
            n.reset_all()
        self.advance_checkpoint()
        self.state.cur_pos = None

    def scen_advance_checkpoint(self, nodes, rnd, trace):
        trace.log('advance_checkpoint')
        self.state.n_advance += 1
        self._checkpoint(nodes)

    def scen_evict(self, nodes, rnd, trace):
        # Checkpoint (resets cursors, releasing pins) THEN drain the follower ingest so later reads
        # fall through to stable. The checkpoint is required to drain everything -- eviction only
        # prunes ingest entries already in stable, so without it the drain might be restricted to evict
        # a big part of the content; and a cursor pinning the ingest leaf blocks eviction, so the reset
        # (in _checkpoint) comes first.
        trace.log('evict')
        self.state.n_evict += 1
        self._checkpoint(nodes)
        follower = nodes[1]
        self.force_evict(follower)

    def scen_full_scan(self, nodes, rnd, trace):
        # full scan of the table, position-breaking.
        trace.log('full_scan')
        self.full_scan(nodes, trace)
        self.state.n_full_scan += 1
        self.state.cur_pos = None

    def scen_bulk_insert(self, nodes, rnd, trace):
        # Insert a batch (~1/10 of the pool) at random keys to grow the tables fast, through the SAME
        # cursors the chain uses (so the insert resets the cursor we operate on). Deliberately NOT
        # checkpointed, so the new entries stay in the follower ingest.
        blocked = self.blocked_keys()
        candidates = [k for k in self.pool if k not in blocked]
        size = min(len(candidates), max(1, round(len(self.pool) * self.weights.bulk_insert_frac)))
        batch = [(k, self.new_value(k)) for k in rnd.sample(candidates, size)]
        trace.log('bulk_insert %r' % ([k for k, _ in batch],))

        def do_node(node):
            for k, v in batch:
                rd = (node.dsc_c.set_key(k), node.dsc_c.set_value(v), node.dsc_c.insert())[-1]
                ra = (node.asc_c.set_key(k), node.asc_c.set_value(v), node.asc_c.insert())[-1]
                self.assertEqual(rd, ra, 'bulk_insert result differs at key=%r layered=%r reference=%r'
                                 ' (trace %s)' % (k, rd, ra, self.trace.path))
        self._txn_scope(nodes, do_node)
        for k, v in batch:
            self.state.py_table[k] = v
        self.state.cur_pos = None   # insert leaves the cursor unpositioned
        self.state.n_bulk_insert += 1

    def _bulk_remove_keys(self, nodes, victims):
        # Per-key remove of the victims through the chain cursors.
        def do_node(node):
            for k in victims:
                rd = (node.dsc_c.set_key(k), node.dsc_c.remove())[-1]
                ra = (node.asc_c.set_key(k), node.asc_c.remove())[-1]
                self.assertEqual(rd, ra, 'bulk_remove result differs at key=%r layered=%r reference=%r'
                                 ' (trace %s)' % (k, rd, ra, self.trace.path))
        self._txn_scope(nodes, do_node)

    def _truncate_range(self, nodes, lo, hi):
        # Range truncate [lo, hi] on the layered + reference tables via dedicated bound cursors.
        def do_node(node):
            for uri in (node.dsc_uri, node.asc_uri):
                lo_c = node.session.open_cursor(uri)
                hi_c = node.session.open_cursor(uri)
                lo_c.set_key(lo); hi_c.set_key(hi)
                node.session.truncate(None, lo_c, hi_c, None)
                lo_c.close(); hi_c.close()
        self._txn_scope(nodes, do_node)

    def scen_bulk_remove(self, nodes, rnd, trace):
        # Delete a large fraction (40/80/100%) of the file at once -- a big-delete merge on the
        # follower -- by per-key remove or one range truncate, through the chain cursors.

        blocked = self.blocked_keys()
        live = sorted(k for k in self.state.py_table if k not in blocked)
        if not live:
            return # Nothing to remove

        # Choose the victims.
        frac = rnd.choice((0.4, 0.8, 1.0))
        n = max(1, round(frac * len(live)))
        start = rnd.randint(0, len(live) - n)
        victims = live[start:start + n]

        # Choose the mode. A truncate range could cover a prepared key, and truncate is not allowed
        # while the step-down timestamp is set.
        bw = self.weights.bulk_remove_mode
        use_truncate = rnd.choices((False, True), weights=(bw.remove, bw.truncate))[0] and \
            self._no_prepare() and self._no_step_down()
        trace.log('bulk_%s frac=%s n=%d' % ('truncate' if use_truncate else 'remove', frac, n))

        if use_truncate:
            self._truncate_range(nodes, victims[0], victims[-1])
        else:
            self._bulk_remove_keys(nodes, victims)

        # Update the state.
        for k in victims:
            del self.state.py_table[k]
        self.state.cur_pos = None
        self.state.n_bulk_remove += 1

    # --- prepared transactions and role changes ---------------------------

    def _choose_prepared_ops(self, rnd):
        # 1..max_keys distinct keys: a live key is updated or removed, an absent one inserted.
        pw = self.weights.prepare_mode
        ops = []
        for _ in range(rnd.randint(1, pw.max_keys)):
            chosen = {k for k, _, _ in ops}
            live = [k for k in self.state.py_table if k not in chosen]
            absent = [k for k in self.pool if k not in self.state.py_table and k not in chosen]
            if live and (not absent or rnd.choices((True, False), weights=(pw.live, pw.absent))[0]):
                key = rnd.choice(live)
                kind = rnd.choices(('update', 'remove'), weights=(pw.update, pw.remove))[0]
            else:
                key, kind = rnd.choice(absent), 'insert'
            ops.append((key, kind, None if kind == 'remove' else self.new_value(key)))
        return sorted(ops)

    @staticmethod
    def _prepared_write(cursor, key, kind, value):
        cursor.set_key(key)
        if kind == 'remove':
            return cursor.remove()
        cursor.set_value(value)
        return cursor.insert() if kind == 'insert' else cursor.update()

    def scen_prepare(self, nodes, rnd, trace):
        # Prepare the same writes on every node, in both tables, through the prepare session.
        s = self.state
        s.ts += 1
        s.prepared_id += 1
        s.prep = Prepared(s.ts, s.prepared_id, self._choose_prepared_ops(rnd))
        trace.log('prepare ts=%d id=%d %r' % (s.prep.ts, s.prep.prepared_id, s.prep.ops))
        config = 'prepare_timestamp=%s,prepared_id=%s' % (
            self.timestamp_str(s.prep.ts), self.prepared_id_str(s.prep.prepared_id))
        for n in nodes:
            n.prep_session.begin_transaction()
            n.prep_open = True
            for key, kind, value in s.prep.ops:
                results = [self._prepared_write(c, key, kind, value)
                           for c in (n.prep_dsc_c, n.prep_asc_c)]
                self.assertEqual(results, [0, 0], 'prepared %s of %r on the %s: layered, reference '
                                 '(trace %s)' % (kind, key, n.role, trace.path))
            n.prep_session.prepare_transaction(config)
        self._assert_prepared_keys_conflict(nodes, s.prep.keys(), trace)

        kinds = [kind for _, kind, _ in s.prep.ops]
        s.cov['prepare_multi_key'] += len(kinds) > 1
        s.cov['prepare_insert'] += 'insert' in kinds
        s.cov['prepare_live_key'] += 'update' in kinds or 'remove' in kinds
        s.cov['prepare_in_step_down'] += not self._no_step_down()

    def _assert_prepared_keys_conflict(self, nodes, keys, trace):
        # A new transaction must conflict on every prepared key in both tables. The other checks
        # only compare the two tables, so this one catches a prepare that neither of them sees.
        for n in nodes:
            session = n.conn.open_session('')
            session.begin_transaction()
            for uri in (n.dsc_uri, n.asc_uri):
                cursor = session.open_cursor(uri)
                for key in sorted(keys):
                    ret = self._op_result(cursor, lambda c: (c.set_key(key), c.search())[1])
                    self.assertEqual(ret[0], wiredtiger.WT_PREPARE_CONFLICT,
                        'prepared key %r does not conflict in %s on the %s: %r (trace %s)\n%s'
                        % (key, uri, n.role, ret, trace.path, trace.tail()))
                cursor.close()
            session.rollback_transaction()
            session.close()

    def scen_prepare_resolve(self, nodes, rnd, trace):
        s = self.state
        prep, pw = s.prep, self.weights.prepare_mode
        if rnd.choices((True, False), weights=(pw.commit, pw.rollback))[0]:
            s.ts += 1
            trace.log('prepare_commit id=%d ts=%d' % (prep.prepared_id, s.ts))
            ts = self.timestamp_str(s.ts)
            for n in nodes:
                n.prep_session.commit_transaction(
                    'commit_timestamp=%s,durable_timestamp=%s' % (ts, ts))
            self._apply_prepared_commit(prep)
            s.cov['prepare_commit'] += 1
        else:
            trace.log('prepare_rollback id=%d' % prep.prepared_id)
            for n in nodes:
                n.prep_session.rollback_transaction()
            s.cov['prepare_rollback'] += 1
        for n in nodes:
            n.prep_open = False
            n.prep_dsc_c.reset()
            n.prep_asc_c.reset()
        s.prep = None

    def _apply_prepared_commit(self, prep):
        # Record the commit in the model, and in the reader's begin-of-transaction copy so that
        # rolling back the reader keeps it. An open snapshot transaction must not write these keys.
        s = self.state
        for table in (s.py_table, s.py_table_snapshot):
            if table is None:
                continue
            for key, kind, value in prep.ops:
                if kind == 'remove':
                    table.pop(key, None)
                else:
                    table[key] = value
        if s.txn is not Txn.NO:
            s.txn_conflict_keys |= prep.keys()

    def scen_step_down(self, nodes, rnd, trace):
        # Set the step-down timestamp above every commit; later commits land above it.
        s = self.state
        s.ts += 1
        s.step_down_ts = s.ts
        trace.log('step_down ts=%d' % s.step_down_ts)
        nodes[0].conn.set_timestamp('step_down_timestamp=' + self.timestamp_str(s.step_down_ts))

    def scen_handoff(self, nodes, rnd, trace):
        # Take the concluding checkpoint at the step-down timestamp and have the follower adopt it.
        # Then, with no transaction running and no cursor positioned, demote and promote.
        s = self.state
        leader, follower = nodes
        trace.log('handoff %s->%s ts=%d' % (leader.label, follower.label, s.step_down_ts))
        for n in nodes:
            n.reset_for_role_change()
        leader.conn.set_timestamp('stable_timestamp=' + self.timestamp_str(s.step_down_ts))
        leader.session.checkpoint()
        self.disagg_advance_checkpoint(follower.conn, leader.conn)
        s.last_advance_checkpoint_ts = s.step_down_ts

        self._save_follower_reads(follower.session)
        leader.conn.reconfigure('disaggregated=(role="follower")')
        follower.conn.reconfigure('disaggregated=(role="leader")')
        # A leader using precise checkpoints needs a stable timestamp, even to close.
        follower.conn.set_timestamp('stable_timestamp=' + self.timestamp_str(s.step_down_ts))
        self._read_split(leader.session, clear=True)   # drop its reads as leader

        leader.role, follower.role = 'follower', 'leader'
        nodes.reverse()              # the driver's list: the leader stays first
        self.cluster.reverse()
        s.step_down_ts = None
        s.cur_pos = None
        s.cov['handoff'] += 1

    def finish_sequence(self, nodes, rnd, trace):
        # Leave no prepared transaction, open transaction or step-down behind.
        if self.state.prep is not None:
            self.scen_prepare_resolve(nodes, rnd, trace)
        if self.state.txn is not Txn.NO:
            self.commit_txn(nodes)
        if self.state.step_down_ts is not None:
            self.scen_handoff(nodes, rnd, trace)
        # A leader using precise checkpoints cannot close a table with data newer than its last
        # checkpoint, which the verification at teardown needs.
        if self._prepare_profile():
            self._checkpoint(nodes)

    # --- operation generation -------------------------------------------

    def _legal(self, op):
        # Which ops are legal in the current transaction context / position.
        if op.when is not None and not op.when():
            return False
        # Reads need an explicit transaction while stepping down or while a prepare is outstanding.
        if op.reads and self.state.txn is Txn.NO and \
                not (self._no_step_down() and self._no_prepare()):
            return False

        txn = self.state.txn
        if op.needs_position and \
                (self.state.cur_pos is None or self.state.cur_pos in self.blocked_keys()):
            return False
        if txn is Txn.NO:
            return op.no_txn
        if not op.in_txn:          # advance_checkpoint / evict not allowed inside a txn
            return False
        if not write_allowed(txn):
            return not op.is_write # no writes in a read-only transaction
        return True

    def run_op(self, nodes, rnd, trace):
        # Pick one legal op by its weight and run it. Each op_* method does its own arg generation,
        # tracing, and state update.
        cands = [op for op in self.ops if self._legal(op)]
        op = rnd.choices(cands, weights=[op.weight for op in cands], k=1)[0]
        if op.uses_reader and op.fn not in (self.op_next, self.op_prev):
            # Any other reader op ends a walk. A transaction begin or commit keeps the cursor where
            # it is, so its next step still repositions from there.
            keeps_position = op.fn == self.op_txn_begin and self.state.walk is not None
            self.state.walk = 'reposition' if keeps_position else None
            self.state.blocked_on = None
        op.fn(nodes, rnd, trace)
        self.record_metrics(op)

    # --- metrics / tracing -----------------------------------------------

    def record_metrics(self, op):
        # Instrumentation (not a product check): op-diversity, positioned-run length, and rising-edge
        # counts of the table reaching a full / empty pool.
        s = self.state
        s.op_counts[op.fn.__name__] = s.op_counts.get(op.fn.__name__, 0) + 1
        if s.cur_pos is not None:
            s.chain_run += 1
        elif s.chain_run:
            s.chain_total += s.chain_run; s.chain_count += 1; s.chain_run = 0
        n = len(s.py_table)
        if n > s.max_n: s.max_n = n
        full, empty = n >= len(self.pool), n == 0
        if full and not s.prev_full:
            s.n_reached_full += 1
        if empty and not s.prev_empty:
            s.n_reached_empty += 1
        s.prev_full, s.prev_empty = full, empty

    def metrics(self):
        # Aggregate run shape (instrumentation + workload-diversity, not a product check).
        s = self.state
        chain_avg = (s.chain_total / s.chain_count) if s.chain_count else 0.0
        stable, ingest = self.follower_read_split()
        stable_frac = (stable / (stable + ingest)) if (stable + ingest) else 0.0
        total = sum(s.op_counts.values()) or 1
        shares = {k: v / total for k, v in s.op_counts.items()}
        top_share = max(shares.values()) if shares else 1.0
        # Effective number of distinct ops = exp(Shannon entropy): ~1 when one op dominates, larger
        # when the stream is diverse. Guards against a degenerate single-op workload.
        eff_ops = math.exp(-sum(p * math.log(p) for p in shares.values() if p > 0)) if shares else 0.0
        return dict(chain_avg=chain_avg, chain_count=s.chain_count, n_reached_full=s.n_reached_full,
                    n_reached_empty=s.n_reached_empty, stable_frac=stable_frac, stable=stable,
                    ingest=ingest, top_share=top_share, eff_ops=eff_ops, shares=shares)

    def follower_read_split(self):
        # Follower layered reads served from stable vs ingest, including those of connections that
        # were the follower before a handoff.
        stable, ingest = self._read_split(self.cluster[1].session)
        return self.past_follower_reads[0] + stable, self.past_follower_reads[1] + ingest

    def _save_follower_reads(self, session):
        # Called on the follower at a handoff: keep its reads, and clear them for its leader period.
        stable, ingest = self._read_split(session, clear=True)
        self.past_follower_reads = (self.past_follower_reads[0] + stable,
                                    self.past_follower_reads[1] + ingest)

    def _read_split(self, session, clear=False):
        # Follower layered reads served from stable vs ingest. Uses only next/prev/search; the search_near
        # stable counter is impure (counts the current_cursor==NULL case, FIXME-WT-15545).
        stat_cursor = session.open_cursor('statistics:', None,
                                          'statistics=(all,clear)' if clear else None)
        try:
            get_stat = lambda name: stat_cursor[getattr(wiredtiger.stat.conn, name)][2]
            stable = get_stat('layered_curs_next_stable') + get_stat('layered_curs_prev_stable') + \
                get_stat('layered_curs_search_stable')
            ingest = get_stat('layered_curs_next_ingest') + get_stat('layered_curs_prev_ingest') + \
                get_stat('layered_curs_search_ingest')
            return stable, ingest
        finally:
            stat_cursor.close()

    def log_metrics(self):
        m = self.metrics()
        self.pr('METRICS: chain_avg=%.1f chain_count=%d n_reached_full=%d n_reached_empty=%d '
                'stable_frac=%.3f stable=%d ingest=%d eff_ops=%.1f top_share=%.1f%%'
                % (m['chain_avg'], m['chain_count'], m['n_reached_full'], m['n_reached_empty'],
                   m['stable_frac'], m['stable'], m['ingest'], m['eff_ops'], 100 * m['top_share']))
        s = self.state
        self.pr('DIAGNOSTIC: max_n=%d pool=%d n_advance=%d n_evict=%d n_bulk_insert=%d n_bulk_remove=%d n_full_scan=%d'
                % (s.max_n, len(self.pool), s.n_advance, s.n_evict, s.n_bulk_insert, s.n_bulk_remove, s.n_full_scan))
        if s.cov:
            self.pr('PREPARE: %s' % ' '.join('%s=%d' % kv for kv in sorted(s.cov.items())))
        dist = ' '.join('%s=%.1f%%' % (k.replace('op_', '').replace('scen_', ''), 100 * m['shares'][k])
                        for k in sorted(m['shares'], key=m['shares'].get, reverse=True))
        self.pr('DIAGNOSTIC: diversity | %s' % dist)
        return m

    def assert_workload_coverage(self):
        # Coverage guard (NOT a product assertion): a failure means the TEST stopped covering a
        # dimension, not that the product is wrong. The per-op layered-vs-reference comparison is what
        # catches product bugs; these floors keep a profile from silently degenerating.
        m = self.metrics()
        s = self.state

        # The merge of two non-empty constituents: the follower must read from stable a real fraction
        # of the time, or it is effectively an ingest-only test. Every tuned profile clears this easily.
        self.assertGreater(m['stable'] + m['ingest'], 0, 'no follower layered reads at all')
        self.assertGreaterEqual(m['stable_frac'], 0.08,
            'follower read from stable too rarely (%.3f) -- merge not exercised' % m['stable_frac'])

        # Both extremes of table size: effectively full (all but at most one key) and empty.
        self.assertGreaterEqual(s.max_n, len(self.pool) - 1,
            'pool never effectively filled -- full-table merge not exercised')
        self.assertGreater(m['n_reached_empty'], 0, 'pool never emptied -- empty-table path not exercised')

        # Diversity: no single op may dominate the stream (the profiles are deliberately balanced).
        self.assertGreaterEqual(m['eff_ops'], 5.0, 'workload not diverse enough (eff_ops=%.1f)' % m['eff_ops'])
        self.assertLessEqual(m['top_share'], 0.45,
            'one op dominates the workload (top_share=%.1f%%)' % (100 * m['top_share']))

        # Positioned chains form, and the txn / scenario surface ran.
        self.assertGreaterEqual(m['chain_avg'], 2.0, 'positioned chains too short (chain_avg=%.1f)' % m['chain_avg'])
        self.assertGreater(s.n_positional, 0, 'no positional update/remove ops were exercised')
        self.assertGreater(s.n_read_ts, 0, 'no read_timestamp (as-of-past) txns were exercised')
        self.assertGreater(s.n_iso_rc, 0, 'no read-committed txns were exercised')
        self.assertGreater(s.n_iso_ru, 0, 'no read-uncommitted txns were exercised')
        self.assertGreater(s.n_full_scan, 0, 'no full_scan ops were exercised')
        self.assertGreater(s.n_bulk_insert, 0, 'no bulk_insert scenarios were exercised')
        self.assertGreater(s.n_bulk_remove, 0, 'no bulk_remove scenarios were exercised')

    def assert_prepare_coverage(self):
        # Coverage guard for the prepare profiles, like assert_workload_coverage.
        cov = self.state.cov
        for name in REQUIRED_PREPARE_COVERAGE:
            self.assertGreater(cov[name], 0, 'prepare coverage: no %s' % name)
        self.assertGreaterEqual(cov['handoff'], 2, 'prepare coverage: fewer than two handoffs')

    def open_trace(self, seed, tag):
        path = os.path.join(os.getcwd(), 'stress_trace_%s_%d.txt' % (tag, seed))
        prof = WORKLOAD_PROFILES[self.profile]
        config = 'profile=%s leader=%s ts=%d mirroring=%s weights=%r' % (
            self.profile, self.cluster[0].label, self.state.ts, prof.get('mirroring'), self.weights)
        self.pr('SEED=%d trace=%s %s' % (seed, path, config))
        return EventTrace(path,
                          'test_layered_cursor_stress seed=%d tag=%s %s' % (seed, tag, config))

    # --- driver ----------------------------------------------------------

    def run_sequence(self, seed, tag, n_ops):
        rnd = random.Random(seed)
        trace = self.open_trace(seed, tag)
        self.trace = trace   # for failure messages raised deep in the write path
        self.rnd = rnd       # for the prepare resolution a permitted conflict forces
        nodes = self.make_nodes(tag)
        try:
            for _ in range(n_ops):
                self.run_op(nodes, rnd, trace)
            self.finish_sequence(nodes, rnd, trace)
            # Scan the tables as a final verification.
            self.full_scan(nodes, trace)
            if self.state.chain_run:   # flush the final positioned run into the average
                self.state.chain_total += self.state.chain_run
                self.state.chain_count += 1
                self.state.chain_run = 0
            self.log_metrics()         # running aggregate over all seeds so far
        finally:
            # A reader txn left open by a mid-sequence failure rolls back when the connection closes
            # at teardown; Node.close rolls back an open prepared transaction.
            for n in nodes:
                n.close()
            trace.close()

    def selected_seed(self):
        # run.py -S w.z (or -R) selects one seed instead of a profile's fixed seeds.
        if not wttest.WiredTigerTestCase._randomseed:
            return None
        seedw, seedz = wttest.getseed()
        return (int(seedw) << 32) | int(seedz)

    # --- tests -----------------------------------------------------------

    def test_smoke(self):
        # Short seeded run with writes, starting from empty tables. The profile dimension crosses every
        # test method, so run the smoke once (on the first profile) rather than once per profile.
        if self.profile != next(iter(WORKLOAD_PROFILES)):
            if self._prepare_profile():
                # A leader using precise checkpoints needs a stable timestamp, even to close.
                self.conn.set_timestamp('stable_timestamp=' + self.timestamp_str(1))
            self.skipTest('smoke is profile-independent; runs once')
        self.setup_connections(Weights())
        self.run_sequence(seed=12345, tag='smoke', n_ops=80)

    def test_workload(self):
        # One balanced workload profile (selected by the scenario) over a few seeds, fresh tables per
        # seed, starting empty. Coverage is asserted on the cumulative shape across the seeds.
        prof = WORKLOAD_PROFILES[self.profile]
        self.setup_connections(prof['weights'], n_keys=prof['n_keys'])
        seed = self.selected_seed()
        if seed is not None:
            # One sequence is too short for the coverage floors.
            self.run_sequence(seed=seed, tag='%s_selected' % self.profile, n_ops=prof['n_ops'])
            return
        for seed in range(prof['seeds']):
            self.run_sequence(seed=seed, tag='%s%d' % (self.profile, seed), n_ops=prof['n_ops'])
        self.assert_workload_coverage()
        if self._prepare_profile():
            self.assert_prepare_coverage()
