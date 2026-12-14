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
# Tests of the next raw key/value batch API on layered tables.

from contextlib import closing # TODO remove
import wiredtiger, wttest
from helper_disagg import disagg_test_class, gen_disagg_storages
from wiredtiger import stat
from wtscenario import make_scenarios

@disagg_test_class
class test_layered_cursor38(wttest.WiredTigerTestCase):
    uri = 'layered:test_layered_cursor38'
    table_config = 'key_format=S,value_format=S'
    nrows = 2000
    conn_base_config = ',create,statistics=(all),'

    disagg_storages = gen_disagg_storages(disagg_only=True)
    sizes = [
        ('batch1', dict(batch_size=1)),
        ('batch64', dict(batch_size=64)),
        ('batch1024', dict(batch_size=1024)),
    ]
    scenarios = make_scenarios(disagg_storages, sizes)

    calls = stat.conn.cursor_next_raw_kv_batch
    requested = stat.conn.cursor_next_raw_kv_batch_requested
    returned = stat.conn.cursor_next_raw_kv_batch_result
    fast = stat.conn.cursor_next_raw_kv_batch_stable_fastpath
    slow_ingest = stat.conn.cursor_next_raw_kv_batch_slow_ingest
    slow_truncates = stat.conn.cursor_next_raw_kv_batch_slow_truncates
    slow_blocked_key = stat.conn.cursor_next_raw_kv_batch_slow_blocked_key
    batch_stats = [calls, requested, returned, fast, slow_ingest, slow_truncates, slow_blocked_key]

    def conn_config(self):
        return self.extensionsConfig() + self.conn_base_config + 'disaggregated=(role="leader")'

    def make_key(self, i):
        return f'key{i:08d}'

    # Stable keys are even numbers, so odd keys can be added to the follower interleaved.
    def setUp(self):
        super().setUp()
        self.session.create(self.uri, self.table_config)
        self.rows = {self.make_key(2 * i): f'stable{2 * i}' for i in range(self.nrows)}
        cursor = self.session.open_cursor(self.uri)
        with self.transaction(commit_timestamp=10):
            for key, value in self.rows.items():
                cursor[key] = value
        cursor.close()
        self.conn.set_timestamp('stable_timestamp=' + self.timestamp_str(10))
        self.session.checkpoint()

    def step_down(self):
        self.conn.reconfigure('disaggregated=(role="follower")')

    def decode(self, raw):
        return raw.rstrip(b'\x00').decode()

    def read_batch(self, cursor):
        return [(self.decode(k), self.decode(v))
                for k, v in cursor.next_raw_key_value_batch(self.batch_size)]

    def read_batches(self, cursor):
        batches = []
        while True:
            batch = self.read_batch(cursor)
            if not batch:
                break
            batches.append(batch)
        return batches

    def stats(self):
        return self.get_stats(self.batch_stats, '', self.session)

    def deltas(self, before):
        after = self.stats()
        return {s: after[s] - before[s] for s in self.batch_stats}

    # Read the whole table in batches, returning the rows.
    def read_table(self):
        before = self.stats()

        cursor = self.session.open_cursor(self.uri)
        batches = self.read_batches(cursor)
        cursor.close()

        rows = [row for batch in batches for row in batch]
        return rows, self.deltas(before)

    def test_leader_reads_stable_directly(self):
        fast = self.get_stat(stat.conn.cursor_next_raw_kv_batch_stable_fastpath)
        rows, _ = self.read_table()
        self.assertEqual(rows, sorted(self.rows.items()))

        self.assertStatGreaterSoon(stat.conn.cursor_next_raw_kv_batch_stable_fastpath, fast)
        self.assertEqual(self.get_stat(stat.conn.cursor_next_raw_kv_batch_slow_ingest), 0)
        self.assertEqual(self.get_stat(stat.conn.cursor_next_raw_kv_batch_slow_truncates), 0)
        self.assertEqual(self.get_stat(stat.conn.cursor_next_raw_kv_batch_slow_blocked_key), 0)

    # A follower always merges with its ingest table, even when nothing has been written to it.
    def test_follower_without_ingest_writes(self):
        self.step_down()
        rows, delta = self.read_table()
        self.assertEqual(rows, sorted(self.rows.items()))
        self.assertEqual(delta[self.fast], 0)
        self.assertGreater(delta[self.slow_ingest], 0)

    # Overwritten, removed and newly inserted keys all show up correctly in the batches.
    def test_follower_merges_ingest(self):
        self.step_down()
        expected = dict(self.rows)
        with closing(self.session.open_cursor(self.uri)) as cursor:
            with self.transaction(commit_timestamp=20):
                for i in (10, 20):
                    key = self.make_key(i)
                    expected[key] = cursor[key] = f'ingest{i}'
                for i in (30, 40):
                    key = self.make_key(i)
                    cursor.set_key(key)
                    self.assertEqual(cursor.remove(), 0)
                    del expected[key]
                for i in (1, 15, 2 * self.nrows + 1):
                    key = self.make_key(i)
                    expected[key] = cursor[key] = f'new{i}'

        rows, delta = self.read_table()
        self.assertEqual(rows, sorted(expected.items()))
        self.assertEqual(delta[self.fast], 0)
        self.assertGreater(delta[self.slow_ingest], 0)

    # Keys inside a truncated range are not returned.
    def test_follower_truncate(self):
        self.step_down()
        inserted = self.get_stat(stat.conn.layered_truncate_list_entries_inserted)
        start, stop = self.make_key(100), self.make_key(200)
        with closing(self.session.open_cursor(self.uri)) as c1, \
             closing(self.session.open_cursor(self.uri)) as c2:
            c1.set_key(start)
            c2.set_key(stop)
            with self.transaction(commit_timestamp=20):
                self.session.truncate(None, c1, c2, None)
        self.assertGreater(self.get_stat(stat.conn.layered_truncate_list_entries_inserted), inserted)

        expected = sorted((k, v) for k, v in self.rows.items() if not start <= k <= stop)
        rows, delta = self.read_table()
        self.assertEqual(rows, expected)
        self.assertEqual(delta[self.fast], 0)
        self.assertGreater(delta[self.slow_truncates], 0)

    # A walk positioned on the leader cannot carry its snapshot over a step-down, so the next batch
    # is refused. After a reset the cursor returns the follower's rows, including writes made after
    # the step-down.
    def test_step_down_mid_walk(self):
        expected = dict(self.rows)
        before = self.stats()
        with closing(self.session.open_cursor(self.uri)) as cursor:
            rows = self.read_batch(cursor)
            self.assertGreater(len(rows), 0)
            self.assertEqual(rows, sorted(self.rows.items())[:len(rows)])
            self.assertGreater(self.deltas(before)[self.fast], 0)

            self.step_down()
            writer = self.conn.open_session('')
            with closing(writer.open_cursor(self.uri)) as wcursor:
                with self.transaction(session=writer, commit_timestamp=20):
                    ingest_key = self.make_key(300)
                    expected[ingest_key] = wcursor[ingest_key] = 'ingest300'

                    new_key = self.make_key(301)
                    expected[new_key] = wcursor[new_key] = 'new301'
            writer.close()

            self.assertRaisesException(wiredtiger.WiredTigerError,
                lambda: self.read_batch(cursor), '/conflict between concurrent operations/')

            cursor.reset()
            rows = [row for batch in self.read_batches(cursor) for row in batch]

        self.assertEqual(rows, sorted(expected.items()))
        self.assertGreater(self.deltas(before)[self.slow_ingest], 0)
