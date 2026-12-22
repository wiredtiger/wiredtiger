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

import time, wiredtiger, wttest
from helper_disagg import disagg_test_class, gen_disagg_storages
from helper_layered_stepdown import LayeredStepdownMixin
from wtscenario import make_scenarios

# A prepared transaction is still open when its node steps down. Between the step-down checkpoint
# and the role change the cache is put under pressure and eviction is asked for the page holding the
# transaction's updates, and the cache is put under pressure again afterwards. A node then steps up,
# either the same one or another one, and the transaction resolves on the node that prepared it. In
# a round trip the other node writes, checkpoints and steps down again, and the node that prepared
# the transaction is the leader once more when it resolves.
@disagg_test_class
class test_layered_stepdown_prepared_evict(LayeredStepdownMixin, wttest.WiredTigerTestCase):
    disagg_storages = gen_disagg_storages(disagg_only=True)
    step_downs = [
        ('blocking', dict(planned=False)),
        ('planned', dict(planned=True)),
    ]
    step_ups = [
        ('same_node_steps_up', dict(other_node=False, round_trip=False)),
        ('other_node_steps_up', dict(other_node=True, round_trip=False)),
        ('round_trip', dict(other_node=True, round_trip=True)),
    ]
    resolutions = [
        ('commit', dict(commit=True)),
        ('rollback', dict(commit=False)),
    ]
    readers = [
        ('no_reader', dict(with_reader=False)),
        ('reader', dict(with_reader=True)),
    ]
    scenarios = make_scenarios(disagg_storages, step_downs, step_ups, resolutions, readers)

    uri = 'layered:test_layered_stepdown_prepared_evict'
    filler_uri = 'layered:test_layered_stepdown_prepared_evict_filler'
    table_config = 'key_format=S,value_format=S,leaf_page_max=4KB'
    old_value = 'old-value'
    new_value = 'new-value'
    other_value = 'other-value'
    pad_value = 'x' * 500
    # Large enough on its own for the page holding it to be split in memory.
    big_value = 'n' * 150000
    nkeys = 5
    npads = 100
    # The filler table is several times the size of the cache.
    filler_batches = 300
    filler_batch_rows = 100
    filler_value = 'f' * 1000
    filler_scans = 5
    timeout = 60
    load_ts = 400
    prepare_ts = 500
    step_down_ts = 550
    # The other node's write and step-down in a round trip.
    other_write_ts = 560
    other_step_down_ts = 570
    resolve_ts = 600

    base_config = 'cache_size=10MB,statistics=(all),precise_checkpoint=true,' + \
        'preserve_prepared=true,'
    conn_config = base_config + 'disaggregated=(role="leader")'

    def read_key(self, key, read_ts, conn=None):
        session = (conn or self.conn).open_session()
        cursor = session.open_cursor(self.uri)
        session.begin_transaction('read_timestamp=' + self.timestamp_str(read_ts))
        try:
            cursor.set_key(key)
            return cursor.get_value() if cursor.search() == 0 else None
        finally:
            session.rollback_transaction()
            session.close()

    # Load the filler table, moving the stable timestamp along so the cache can be evicted.
    def load_filler(self):
        cursor = self.session.open_cursor(self.filler_uri)
        for batch in range(self.filler_batches):
            ts = batch + 2
            # A full cache can roll a batch back. Give eviction time and load the batch again.
            deadline = time.time() + self.timeout
            while True:
                self.session.begin_transaction()
                try:
                    for row in range(self.filler_batch_rows):
                        cursor[f'filler{batch:03}-{row:05}'] = self.filler_value
                    break
                except wiredtiger.WiredTigerRollbackError:
                    self.session.rollback_transaction()
                    self.assertLess(time.time(), deadline, 'filler load kept rolling back')
                    time.sleep(0.1)
            self.session.commit_transaction('commit_timestamp=' + self.timestamp_str(ts))
            self.set_global_ts(1, ts)
        cursor.close()
        self.session.checkpoint()

    # The other node holds the leader role for a while: it cannot read the prepared keys, writes a
    # key the prepared transaction left alone, checkpoints and steps down.
    def other_node_term(self, other, prepared_key, neighbour_key):
        self.assertEqual(self.read_key(prepared_key, self.load_ts, other), self.old_value)
        self.assertRaisesException(wiredtiger.WiredTigerError,
            lambda: self.read_key(prepared_key, self.step_down_ts, other),
            '/conflict with a prepared update/')

        session = other.open_session()
        cursor = session.open_cursor(self.uri)
        session.begin_transaction()
        cursor[neighbour_key] = self.other_value
        session.commit_transaction('commit_timestamp=' + self.timestamp_str(self.other_write_ts))
        cursor.close()

        if self.planned:
            other.set_timestamp(
                'step_down_timestamp=' + self.timestamp_str(self.other_step_down_ts))
        other.set_timestamp('stable_timestamp=' + self.timestamp_str(self.other_step_down_ts))
        session.checkpoint()
        session.close()
        other.reconfigure('disaggregated=(role="follower")')

    # Read the whole filler table, which pushes everything else out of the cache.
    def scan_filler(self):
        session = self.conn.open_session()
        cursor = session.open_cursor(self.filler_uri)
        session.begin_transaction('read_timestamp=' + self.timestamp_str(self.load_ts))
        rows = 0
        while cursor.next() == 0:
            rows += 1
        self.assertEqual(rows, self.filler_batches * self.filler_batch_rows)
        session.rollback_transaction()
        session.close()

    def test_resolve_after_step_up(self):
        other = self.wiredtiger_open('follower', self.extensionsConfig() + ',create,' +
            self.base_config + 'disaggregated=(role="follower")')
        other_session = other.open_session()

        self.set_global_ts(1, 1)
        for session in (self.session, other_session):
            session.create(self.uri, self.table_config)
            session.create(self.filler_uri, self.table_config)
        self.load_filler()

        # The table's only leaf page is many times the maximum page size and has not been written.
        keys = [f'key{n}' for n in range(self.nkeys)]
        pads = [f'pad{n:04}' for n in range(self.npads)]
        self.write_at(self.uri, {key: self.old_value for key in keys}, self.load_ts)
        self.write_at(self.uri, {pad: self.pad_value for pad in pads}, self.load_ts)
        original_rows = sorted([[key, self.old_value] for key in keys] +
            [[pad, self.pad_value] for pad in pads])

        if self.with_reader:
            # Open the live constituent before demotion so reads cannot switch to a checkpoint.
            reader_session = self.conn.open_session('debug=(allow_internal_access=true)')
            reader = reader_session.open_cursor(self.stable_uri(self.uri))
            reader_session.begin_transaction('read_timestamp=' + self.timestamp_str(self.load_ts))
            self.assertEqual(list(reader), original_rows)
            reader.reset()

        # Prepare updates throughout the page. The last one, to the table's last key, makes the
        # page large enough to be split in memory.
        prepared_keys = keys[::2] + pads[::4]
        prepared = self.conn.open_session()
        cursor = prepared.open_cursor(self.uri)
        prepared.begin_transaction()
        for key in prepared_keys:
            cursor[key] = self.new_value
        cursor[pads[-1]] = self.big_value
        cursor.close()
        prepared.prepare_transaction('prepare_timestamp=' + self.timestamp_str(self.prepare_ts) +
            ',prepared_id=' + self.prepared_id_str(1))

        # The step-down checkpoint writes the prepared updates.
        if self.planned:
            self.set_step_down_ts(self.step_down_ts)
        self.set_global_ts(1, self.step_down_ts)
        self.session.checkpoint()
        (meta, lsn) = self.disagg_get_checkpoint_install(self.conn)

        # Before the role changes, put the cache under pressure and ask for the page to be evicted
        # from either end.
        for _ in range(self.filler_scans):
            self.scan_filler()
        evictor = self.conn.open_session('debug=(release_evict_page)')
        evict_cursor = evictor.open_cursor(self.uri)
        for key in (keys[1], pads[-1]):
            evictor.begin_transaction('read_timestamp=' + self.timestamp_str(self.load_ts))
            evict_cursor.set_key(key)
            self.assertEqual(evict_cursor.search(), 0)
            evict_cursor.reset()
            evictor.rollback_transaction()
        evict_cursor.close()
        evictor.close()

        self.conn.reconfigure('disaggregated=(role="follower")')

        for _ in range(self.filler_scans):
            self.scan_filler()

        if self.other_node:
            other.reconfigure(f'disaggregated=(checkpoint_meta="{meta}",checkpoint_lsn={lsn},' +
                'role="leader")')
            other.set_timestamp('stable_timestamp=' + self.timestamp_str(self.step_down_ts))
        else:
            self.conn.reconfigure('disaggregated=(role="leader")')

        if self.round_trip:
            if self.with_reader:
                self.assertEqual(list(reader), original_rows)
                reader.reset()
            self.other_node_term(other, keys[0], keys[1])

            # The node that prepared the transaction steps up from the other node's checkpoint.
            (meta, lsn) = self.disagg_get_checkpoint_install(other)
            self.conn.reconfigure(f'disaggregated=(checkpoint_meta="{meta}",' +
                f'checkpoint_lsn={lsn},role="leader")')
            self.conn.set_timestamp(
                'stable_timestamp=' + self.timestamp_str(self.other_step_down_ts))
            for _ in range(self.filler_scans):
                self.scan_filler()

        if self.with_reader:
            self.assertEqual(list(reader), original_rows)
            reader.reset()

        ts = self.timestamp_str(self.resolve_ts)
        if self.commit:
            self.assertEqual(prepared.commit_transaction(
                f'commit_timestamp={ts},durable_timestamp={ts}'), 0)
        else:
            self.assertEqual(prepared.rollback_transaction(f'rollback_timestamp={ts}'), 0)
        prepared.close()

        # What each node's readers see before and after the transaction resolved.
        def check_resolved(conn=None):
            resolved_value = self.new_value if self.commit else self.old_value
            neighbour_value = self.other_value if self.round_trip else self.old_value
            self.assertEqual(self.read_key(keys[0], self.resolve_ts - 1, conn), self.old_value)
            self.assertEqual(self.read_key(keys[0], self.resolve_ts + 1, conn), resolved_value)
            self.assertEqual(self.read_key(keys[1], self.step_down_ts, conn), self.old_value)
            for read_ts in (self.resolve_ts - 1, self.resolve_ts + 1):
                self.assertEqual(self.read_key(keys[1], read_ts, conn), neighbour_value)
            self.assertEqual(self.read_key(pads[-1], self.resolve_ts - 1, conn), self.pad_value)
            self.assertEqual(self.read_key(pads[-1], self.resolve_ts + 1, conn),
                self.big_value if self.commit else self.pad_value)
        check_resolved()

        if self.with_reader:
            self.assertEqual(list(reader), original_rows)
            reader_session.rollback_transaction()
            reader.close()
            reader_session.close()

        # Leave a clean tree for verification at teardown.
        if not self.other_node or self.round_trip:
            self.set_global_ts(1, self.resolve_ts)
            self.session.checkpoint()
        if self.round_trip:
            # The other node reads the resolution from the checkpoint.
            self.disagg_advance_checkpoint_and_wait(other)
            check_resolved(other)
        other_session.close()
        other.close()
