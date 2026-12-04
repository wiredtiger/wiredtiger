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

import wiredtiger, wttest
from wiredtiger import stat
from helper_disagg import disagg_test_class, gen_disagg_storages
from helper_layered_stepdown import LayeredStepdownMixin
from wtscenario import make_scenarios

# test_layered_async_stepdown15.py
#    A transaction with no read timestamp that began on the leader keeps reading its snapshot once
#    the step-down completes. Commits it could not see stay invisible, whether they are in the
#    step-down checkpoint or were written while the step-down timestamp was set, and the node does
#    not adopt a newer checkpoint until the transaction ends.
@disagg_test_class
class test_layered_async_stepdown15(LayeredStepdownMixin, wttest.WiredTigerTestCase):
    conn_base_config = 'statistics=(all),precise_checkpoint=true,'
    write_modes = [
        ('mirrored', dict(write_mirroring=True)),
        ('ingest_only', dict(write_mirroring=False)),
    ]
    # When the reader takes its snapshot: before the step-down timestamp is set, or after it, once
    # the first writes above the cutoff have committed.
    readers = [
        ('reader_before_cutoff', dict(reader_in_window=False)),
        ('reader_in_window', dict(reader_in_window=True)),
    ]
    # Whether this is the node's first term as leader, or it followed another leader before.
    terms = [
        ('first_term', dict(followed_before=False)),
        ('followed_before', dict(followed_before=True)),
    ]
    def conn_config(self):
        return self.conn_base_config + \
            f'disaggregated=(stepdown_write_mirroring={str(self.write_mirroring).lower()},role="leader")'

    disagg_storages = gen_disagg_storages(disagg_only=True)
    scenarios = make_scenarios(disagg_storages, write_modes, readers, terms)

    test_name = __qualname__

    uri = f'layered:{test_name}'
    aux_uri = f'layered:{test_name}_aux'
    late_uri = f'layered:{test_name}_late'
    term_uri = f'layered:{test_name}_term'
    table_config = 'key_format=S,value_format=S'

    # Enough rows, with values large enough, to spread the table over many pages.
    nrows = 2000
    pad = 'x' * 200

    def conn_stat(self, which, conn=None):
        session = (conn or self.conn).open_session('')
        cursor = session.open_cursor('statistics:', None, None)
        value = cursor[which][2]
        cursor.close()
        session.close()
        return value

    # Start the node's term as leader. In the followed_before scenario the node first steps down,
    # picks up a checkpoint another leader wrote, and takes over again.
    def start_term(self):
        self.set_global_ts(1, 1)
        if not self.followed_before:
            return
        self.conn.reconfigure('disaggregated=(role="follower")')
        conn_b = self.wiredtiger_open('follower', self.extensionsConfig() + ',create,' +
            self.conn_base_config + 'disaggregated=(role="follower")')
        conn_b.reconfigure('disaggregated=(role="leader")')
        session_b = conn_b.open_session('')
        session_b.create(self.term_uri, self.table_config)
        cursor_b = session_b.open_cursor(self.term_uri, None, None)
        session_b.begin_transaction()
        cursor_b['k'] = 'v2'
        session_b.commit_transaction('commit_timestamp=' + self.timestamp_str(2))

        # Advance this node's transaction ids well past the other node's.
        for i in range(2000):
            session_b.begin_transaction()
            cursor_b['burn'] = str(i)
            session_b.commit_transaction('commit_timestamp=' + self.timestamp_str(2))
        session_b.begin_transaction()
        cursor_b['k'] = 'v3'
        cursor_b.set_key('burn')
        self.assertEqual(cursor_b.remove(), 0)
        session_b.commit_transaction('commit_timestamp=' + self.timestamp_str(3))
        cursor_b.close()
        conn_b.set_timestamp('oldest_timestamp=' + self.timestamp_str(1) +
            ',stable_timestamp=' + self.timestamp_str(3))
        session_b.checkpoint()
        session_b.close()
        self.disagg_advance_checkpoint_and_wait(self.conn, conn_b)
        conn_b.reconfigure('disaggregated=(role="follower")')
        conn_b.close()
        self.conn.reconfigure('disaggregated=(role="leader")')

    # Commit a batch of writes and removes at one timestamp, and mirror it in the model.
    def commit(self, uri, model, writes, removes, ts):
        cursor = self.session.open_cursor(uri, None, None)
        self.session.begin_transaction()
        for k, v in writes.items():
            cursor[k] = v
            model[k] = v
        for k in removes:
            cursor.set_key(k)
            self.assertEqual(cursor.remove(), 0)
            del model[k]
        self.session.commit_transaction('commit_timestamp=' + self.timestamp_str(ts))
        cursor.close()

    def scan(self, cursor, forward=True):
        cursor.reset()
        rows = []
        step = cursor.next if forward else cursor.prev
        while step() == 0:
            rows.append((cursor.get_key(), cursor.get_value()))
        return rows

    # Begin the reader's transaction and make it read, so its snapshot is in use on the leader.
    def begin_reader(self):
        rsession = self.conn.open_session()
        rsession.begin_transaction()
        acur = rsession.open_cursor(self.aux_uri, None, None)
        self.assertEqual(acur['anchor'], 'a')
        acur.close()
        return rsession

    # Check a cursor returns exactly the model: both walks and a point read of every key that is
    # present or absent.
    def check_view(self, cursor, model, absent):
        expected = sorted(model.items())
        self.assertEqual(self.scan(cursor), expected)
        self.assertEqual(self.scan(cursor, forward=False), expected[::-1])
        for k, v in expected:
            self.assertEqual(cursor[k], v)
        for k in absent:
            cursor.set_key(k)
            self.assertEqual(cursor.search(), wiredtiger.WT_NOTFOUND, k)
        cursor.reset()

    # The reader opens its cursor on the table only after the step-down, so the stepped-down node
    # has to serve every row of the snapshot.
    def test_reader_opens_cursor_after_step_down(self):
        self.start_term()
        self.session.create(self.uri, self.table_config)
        self.session.create(self.aux_uri, self.table_config)
        self.write_at(self.aux_uri, {'anchor': 'a'}, 10)

        model = {}
        keys = [f'k{i:05d}' for i in range(self.nrows)]
        self.commit(self.uri, model, {k: 'base' + self.pad for k in keys}, [], 10)

        rsession = None
        if not self.reader_in_window:
            rsession = self.begin_reader()
            snapshot = dict(model)

        # Commits at or below the cutoff, which the step-down checkpoint includes: two rounds of
        # updates to the same keys, removes and inserts.
        self.commit(self.uri, model, {k: 'upd1' + self.pad for k in keys[::3]}, [], 12)
        self.commit(self.uri, model, {k: 'upd2' + self.pad for k in keys[::3]}, [], 14)
        self.commit(self.uri, model, {}, keys[1::5], 15)
        self.commit(self.uri, model, {f'n{i:05d}': 'new' + self.pad for i in range(200)}, [], 16)

        # Commits above the cutoff, kept on this node for the follower role.
        self.set_step_down_ts(20)
        self.commit(self.uri, model, {k: 'win1' + self.pad for k in keys[::7]}, keys[2::15], 30)
        self.commit(self.uri, model, {f'w{i:05d}': 'win1' + self.pad for i in range(100)}, [], 31)

        if self.reader_in_window:
            rsession = self.begin_reader()
            snapshot = dict(model)

        self.commit(self.uri, model, {k: 'win2' + self.pad for k in keys[3::9]}, keys[4::15], 32)
        self.commit(self.uri, model, {f'x{i:05d}': 'win2' + self.pad for i in range(100)}, [], 33)

        self.complete_step_down(20)

        refused = self.conn_stat(stat.conn.layered_curs_open_stable_refused)
        rcur = rsession.open_cursor(self.uri, None, None)
        self.check_view(rcur, snapshot, [k for k in model if k not in snapshot])

        # A table only the earlier leader wrote is served from that leader's checkpoint, all of
        # which predates the snapshot.
        if self.followed_before:
            tcur = rsession.open_cursor(self.term_uri, None, None)
            self.check_view(tcur, {'k': 'v3'}, [])
            tcur.close()
        self.assertEqual(self.conn_stat(stat.conn.layered_curs_open_stable_refused), refused)

        # The next transaction on the same cursor reads everything committed.
        rsession.rollback_transaction()
        rsession.begin_transaction()
        self.check_view(rcur, model, [k for k in snapshot if k not in model])
        rsession.rollback_transaction()
        rcur.close()
        rsession.close()

    # The step-down checkpoint writes the changes made after an earlier checkpoint as page deltas,
    # and the stepped-down node rebuilds the pages from them. The reader still gets its snapshot,
    # including the rows removed after it.
    def test_reader_reads_pages_with_deltas(self):
        self.start_term()
        self.session.create(self.uri, self.table_config)
        self.session.create(self.aux_uri, self.table_config)
        self.write_at(self.aux_uri, {'anchor': 'a'}, 10)

        # A table small enough to stay on one page, checkpointed before it changes.
        model = {}
        keys = [f'k{i:03d}' for i in range(100)]
        self.commit(self.uri, model, {k: 'base' + 'x' * 100 for k in keys}, [], 10)
        self.conn.set_timestamp('stable_timestamp=' + self.timestamp_str(10))
        self.session.checkpoint()

        rsession = None
        if not self.reader_in_window:
            rsession = self.begin_reader()
            snapshot = dict(model)

        # A few changes at or below the cutoff, then a few above it.
        self.commit(self.uri, model, {k: 'upd' for k in keys[::10]}, keys[5::12], 15)
        self.commit(self.uri, model, {'n001': 'new'}, [], 16)
        self.set_step_down_ts(20)
        self.commit(self.uri, model, {'k003': 'win', 'w001': 'win'}, ['k007'], 30)

        if self.reader_in_window:
            rsession = self.begin_reader()
            snapshot = dict(model)

        self.complete_step_down(20)

        pages_with_deltas = self.conn_stat(stat.conn.cache_read_leaf_delta)
        rcur = rsession.open_cursor(self.uri, None, None)
        self.check_view(rcur, snapshot, [k for k in model if k not in snapshot])
        self.assertGreater(self.conn_stat(stat.conn.cache_read_leaf_delta), pages_with_deltas)
        rsession.rollback_transaction()
        rcur.close()
        rsession.close()

    # Another node takes over and writes a newer checkpoint. The stepped-down node does not adopt
    # it while the reader's transaction is active, and adopts it once the transaction ends.
    def test_newer_checkpoint_waits_for_reader(self):
        self.start_term()
        for uri in (self.uri, self.aux_uri, self.late_uri):
            self.session.create(uri, self.table_config)
        self.write_at(self.aux_uri, {'anchor': 'a'}, 10)

        model = {}
        late_model = {}
        self.commit(self.uri, model, {f'k{i:03d}': 'base' for i in range(100)}, [], 10)
        self.commit(self.late_uri, late_model, {f'k{i:03d}': 'base' for i in range(100)}, [], 10)

        rsession = None
        if not self.reader_in_window:
            rsession = self.begin_reader()
            snapshot, late_snapshot = dict(model), dict(late_model)

        self.commit(self.uri, model, {'k001': 'upd'}, ['k002'], 15)
        self.commit(self.late_uri, late_model, {'k001': 'upd'}, ['k002'], 15)

        self.set_step_down_ts(20)
        window = {'k003': 'win', 'w001': 'win'}
        self.commit(self.uri, model, window, ['k004'], 30)

        if self.reader_in_window:
            rsession = self.begin_reader()
            snapshot, late_snapshot = dict(model), dict(late_model)

        self.complete_step_down(20)

        # Node B picks up the step-down checkpoint and takes over. It applies the writes above
        # the cutoff, as replication would, writes more, and checkpoints.
        conn_b = self.wiredtiger_open('follower', self.extensionsConfig() + ',create,' +
            self.conn_base_config + 'disaggregated=(role="follower")')
        self.disagg_advance_checkpoint(conn_b, self.conn)
        conn_b.reconfigure('disaggregated=(role="leader")')
        session_b = conn_b.open_session('')
        cursor_b = session_b.open_cursor(self.uri, None, None)
        session_b.begin_transaction()
        for k, v in window.items():
            cursor_b[k] = v
        cursor_b.set_key('k004')
        self.assertEqual(cursor_b.remove(), 0)
        session_b.commit_transaction('commit_timestamp=' + self.timestamp_str(30))
        session_b.begin_transaction()
        cursor_b['k005'] = 'from-b'
        cursor_b['b001'] = 'from-b'
        session_b.commit_transaction('commit_timestamp=' + self.timestamp_str(40))
        cursor_b.close()
        cursor_b = session_b.open_cursor(self.late_uri, None, None)
        session_b.begin_transaction()
        cursor_b['k005'] = 'from-b'
        session_b.commit_transaction('commit_timestamp=' + self.timestamp_str(40))
        cursor_b.close()
        conn_b.set_timestamp('stable_timestamp=' + self.timestamp_str(40))
        session_b.checkpoint()
        session_b.close()

        # Deliver B's checkpoint to this node. The reader's transaction is active, so the node
        # keeps its own checkpoint.
        deferred = self.conn_stat(stat.conn.disagg_checkpoint_defer)
        self.disagg_advance_checkpoint(self.conn, conn_b)
        self.assertGreater(self.conn_stat(stat.conn.disagg_checkpoint_defer), deferred)
        self.assertLess(self.conn_stat(stat.conn.disagg_checkpoint_meta_lsn),
            self.conn_stat(stat.conn.disagg_checkpoint_delivered_lsn))

        # The reader opens both tables for the first time and reads its snapshot.
        rcur = rsession.open_cursor(self.uri, None, None)
        self.check_view(rcur, snapshot,
            [k for k in list(model) + ['k005', 'b001'] if k not in snapshot])
        late_rcur = rsession.open_cursor(self.late_uri, None, None)
        self.check_view(late_rcur, late_snapshot, [])
        self.assertLess(self.conn_stat(stat.conn.disagg_checkpoint_meta_lsn),
            self.conn_stat(stat.conn.disagg_checkpoint_delivered_lsn))

        # Once the reader's transaction ends the node adopts B's checkpoint, and a transaction that
        # opens its cursors afterwards reads B's writes.
        rsession.rollback_transaction()
        rcur.close()
        late_rcur.close()
        self.disagg_wait_for_adoption(self.conn)
        model.update({'k005': 'from-b', 'b001': 'from-b'})
        late_model['k005'] = 'from-b'
        rsession.begin_transaction()
        rcur = rsession.open_cursor(self.uri, None, None)
        self.check_view(rcur, model, ['k002', 'k004'])
        late_rcur = rsession.open_cursor(self.late_uri, None, None)
        self.check_view(late_rcur, late_model, ['k002'])
        rsession.rollback_transaction()
        rcur.close()
        late_rcur.close()
        rsession.close()

        conn_b.reconfigure('disaggregated=(role="follower")')
        conn_b.close()
