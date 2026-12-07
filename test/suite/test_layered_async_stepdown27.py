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

# test_layered_async_stepdown27.py
#    A transaction with no read timestamp that began on the leader keeps its snapshot after the
#    step-down for content the step-down checkpoint holds outside the table's own pages: older
#    versions in the history store, a prepared transaction that became durable above the cutoff,
#    and a range removed by fast truncate. A newer checkpoint from another node delivered while
#    the transaction is active is only adopted once it ends.
@disagg_test_class
class test_layered_async_stepdown27(LayeredStepdownMixin, wttest.WiredTigerTestCase):
    conn_base_config = 'statistics=(all),precise_checkpoint=true,'
    write_modes = [
        ('mirrored', dict(write_mirroring=True)),
        ('ingest_only', dict(write_mirroring=False)),
    ]
    deliveries = [
        ('own_checkpoint', dict(foreign_checkpoint=False)),
        ('foreign_checkpoint', dict(foreign_checkpoint=True)),
    ]
    disagg_storages = gen_disagg_storages(disagg_only=True)
    scenarios = make_scenarios(disagg_storages, write_modes, deliveries)

    def conn_config(self):
        return self.conn_base_config + \
            f'disaggregated=(stepdown_write_mirroring={str(self.write_mirroring).lower()},role="leader")'

    test_name = __qualname__
    uri = f'layered:{test_name}'
    aux_uri = f'layered:{test_name}_aux'
    table_config = 'key_format=S,value_format=S'
    pad = 'x' * 200

    def create_tables(self):
        self.set_global_ts(1, 1)
        self.session.create(self.uri, self.table_config)
        self.session.create(self.aux_uri, self.table_config)
        self.write_at(self.aux_uri, {'anchor': 'a'}, 10)

    # Another node takes over from the step-down checkpoint, replays the given writes above the
    # cutoff as replication would, writes the auxiliary table and checkpoints. Its checkpoint is
    # delivered here while the readers are active, so it must not be adopted.
    def deliver_foreign_checkpoint(self, replay=()):
        if not self.foreign_checkpoint:
            return None
        conn_b = self.wiredtiger_open('follower', self.extensionsConfig() + ',create,' +
            self.conn_base_config + 'disaggregated=(role="follower")')
        self.disagg_advance_checkpoint(conn_b, self.conn)
        conn_b.reconfigure('disaggregated=(role="leader")')
        session_b = conn_b.open_session('')
        for uri, items, ts in list(replay) + [(self.aux_uri, {'b': 'from-b'}, 30)]:
            cursor_b = session_b.open_cursor(uri, None, None)
            session_b.begin_transaction()
            for k, v in items.items():
                cursor_b[k] = v
            session_b.commit_transaction('commit_timestamp=' + self.timestamp_str(ts))
            cursor_b.close()
        conn_b.set_timestamp('stable_timestamp=' + self.timestamp_str(30))
        session_b.checkpoint()
        session_b.close()

        deferred = self.conn_stat(stat.conn.disagg_checkpoint_defer)
        self.disagg_advance_checkpoint(self.conn, conn_b)
        self.assertGreater(self.conn_stat(stat.conn.disagg_checkpoint_defer), deferred)
        self.assert_adoption_deferred(conn_b)
        return conn_b

    def assert_adoption_deferred(self, conn_b):
        if conn_b is not None:
            self.assertLess(self.conn_stat(stat.conn.disagg_checkpoint_meta_lsn),
                self.conn_stat(stat.conn.disagg_checkpoint_delivered_lsn))

    # Once the readers have ended the node adopts the other node's checkpoint.
    def finish_foreign_checkpoint(self, conn_b):
        if conn_b is None:
            return
        self.disagg_wait_for_adoption(self.conn)
        self.assertEqual(self.read_kvs_at(self.aux_uri, 40), {'anchor': 'a', 'b': 'from-b'})
        conn_b.reconfigure('disaggregated=(role="follower")')
        conn_b.close()

    def conn_stat(self, which):
        cursor = self.session.open_cursor('statistics:', None, None)
        value = cursor[which][2]
        cursor.close()
        return value

    def stable_stat(self, which):
        cursor = self.session.open_cursor('statistics:' + self.stable_uri(self.uri), None, None)
        value = cursor[which][2]
        cursor.close()
        return value

    def checkpoint_at(self, ts):
        self.conn.set_timestamp('stable_timestamp=' + self.timestamp_str(ts))
        self.session.checkpoint()

    def evict_all(self, keys):
        cursor = self.session.open_cursor(self.uri, None, 'debug=(release_evict)')
        self.session.begin_transaction()
        for k in keys:
            cursor.set_key(k)
            self.assertEqual(cursor.search(), 0)
            cursor.reset()
        self.session.rollback_transaction()
        cursor.close()

    def scan(self, cursor):
        cursor.reset()
        rows = {}
        while cursor.next() == 0:
            rows[cursor.get_key()] = cursor.get_value()
        cursor.reset()
        return rows

    # Begin a transaction on a new session and read, so its snapshot is taken now.
    def begin_reader(self, key):
        rsession = self.conn.open_session()
        rcur = rsession.open_cursor(self.uri, None, None)
        rsession.begin_transaction()
        rcur.set_key(key)
        self.assertEqual(rcur.search(), 0)
        rcur.reset()
        return rsession, rcur

    # The keys updated after the reader's snapshot have their snapshot versions only in the history
    # store of the step-down checkpoint, so the reader must find them there.
    def test_reader_reads_history_store(self):
        self.create_tables()
        keys = [f'k{i:04d}' for i in range(500)]
        self.write_at(self.uri, {k: 'base' + self.pad for k in keys}, 10)
        self.checkpoint_at(10)
        self.evict_all(keys)

        rsession, rcur = self.begin_reader(keys[0])

        updated = keys[::4]
        self.write_at(self.uri, {k: 'upd1' + self.pad for k in updated}, 12)
        self.write_at(self.uri, {k: 'upd2' + self.pad for k in updated}, 14)
        self.set_step_down_ts(20)
        self.complete_step_down(20)
        conn_b = self.deliver_foreign_checkpoint()

        hs_reads = self.conn_stat(stat.conn.cache_hs_read)
        self.assertEqual(self.scan(rcur), {k: 'base' + self.pad for k in keys})
        for k in updated:
            self.assertEqual(rcur[k], 'base' + self.pad)
        self.assertGreater(self.conn_stat(stat.conn.cache_hs_read), hs_reads)
        self.assert_adoption_deferred(conn_b)
        rsession.rollback_transaction()

        # A timestamped reader on the same checkpoint gets the intermediate version.
        rsession.begin_transaction('read_timestamp=' + self.timestamp_str(12))
        for k in updated:
            self.assertEqual(rcur[k], 'upd1' + self.pad)
        rsession.rollback_transaction()

        rsession.begin_transaction()
        for k in updated:
            self.assertEqual(rcur[k], 'upd2' + self.pad)
        rsession.rollback_transaction()
        rcur.close()
        rsession.close()
        self.finish_foreign_checkpoint(conn_b)

    # A prepared transaction that began before the cutoff becomes durable above it, so its commit
    # also writes the update to ingest. A snapshot from before the commit must not see either copy.
    def test_prepared_straddler_stays_invisible(self):
        self.create_tables()
        self.write_at(self.uri, {'a': 'base', 'p': 'base', 'z': 'base'}, 10)

        rsession, rcur = self.begin_reader('a')

        psession = self.conn.open_session()
        pcur = psession.open_cursor(self.uri, None, None)
        psession.begin_transaction()
        pcur['p'] = 'prepared'
        pcur['q'] = 'prepared'
        psession.prepare_transaction('prepare_timestamp=' + self.timestamp_str(15))
        self.set_step_down_ts(20)
        psession.commit_transaction('commit_timestamp=' + self.timestamp_str(25) +
            ',durable_timestamp=' + self.timestamp_str(25))
        pcur.close()
        psession.close()

        wsession, wcur = self.begin_reader('a')
        self.complete_step_down(20)
        conn_b = self.deliver_foreign_checkpoint(
            [(self.uri, {'p': 'prepared', 'q': 'prepared'}, 25)])

        before = {'a': 'base', 'p': 'base', 'z': 'base'}
        after = {'a': 'base', 'p': 'prepared', 'q': 'prepared', 'z': 'base'}
        self.assertEqual(self.scan(rcur), before)
        rcur.set_key('q')
        self.assertEqual(rcur.search(), wiredtiger.WT_NOTFOUND)
        self.assertEqual(rcur['p'], 'base')
        self.assertEqual(self.scan(wcur), after)
        self.assertEqual(wcur['p'], 'prepared')
        self.assert_adoption_deferred(conn_b)

        for session in (rsession, wsession):
            session.rollback_transaction()
        rsession.begin_transaction()
        self.assertEqual(self.scan(rcur), after)
        rsession.rollback_transaction()
        for session in (rsession, wsession):
            session.close()
        self.finish_foreign_checkpoint(conn_b)

    # A fast truncate committed after the reader's snapshot leaves deleted pages in the step-down
    # checkpoint. The reader must still see every row the truncate removed.
    def test_fast_truncate_after_snapshot(self):
        self.create_tables()
        keys = [f'k{i:04d}' for i in range(1000)]
        self.write_at(self.uri, {k: 'base' + self.pad for k in keys}, 10)
        self.checkpoint_at(10)
        self.evict_all(keys)

        rsession, rcur = self.begin_reader(keys[0])

        fast_deleted = self.stable_stat(stat.dsrc.cursor_truncate_fast_delete_pages)
        start = self.session.open_cursor(self.uri, None, None)
        stop = self.session.open_cursor(self.uri, None, None)
        start.set_key(keys[100])
        stop.set_key(keys[899])
        self.session.begin_transaction()
        self.session.truncate(None, start, stop, None)
        self.session.commit_transaction('commit_timestamp=' + self.timestamp_str(15))
        start.close()
        stop.close()
        self.assertGreater(
            self.stable_stat(stat.dsrc.cursor_truncate_fast_delete_pages), fast_deleted)

        self.set_step_down_ts(20)
        self.complete_step_down(20)
        conn_b = self.deliver_foreign_checkpoint()

        self.assertEqual(self.scan(rcur), {k: 'base' + self.pad for k in keys})
        self.assertEqual(rcur[keys[500]], 'base' + self.pad)
        self.assert_adoption_deferred(conn_b)
        rsession.rollback_transaction()

        rsession.begin_transaction()
        remaining = keys[:100] + keys[900:]
        self.assertEqual(self.scan(rcur), {k: 'base' + self.pad for k in remaining})
        rsession.rollback_transaction()
        rcur.close()
        rsession.close()
        self.finish_foreign_checkpoint(conn_b)
