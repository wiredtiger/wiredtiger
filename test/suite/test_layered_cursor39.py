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

import wiredtiger, wttest
from helper_disagg import disagg_test_class, gen_disagg_storages
from wiredtiger import stat
from wtscenario import make_scenarios

@disagg_test_class
class test_layered_cursor39(wttest.WiredTigerTestCase):
    uri = 'layered:test_layered_cursor39'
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

    def conn_config(self):
        return self.extensionsConfig() + self.conn_base_config + 'disaggregated=(role="leader")'

    def make_key(self, i):
        return f'key{i:08d}'

    # Stable keys are even numbers, so odd keys can be added to the follower interleaved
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

    def read_table(self):
        cursor = self.session.open_cursor(self.uri)
        batches = self.read_batches(cursor)
        cursor.close()
        return [row for batch in batches for row in batch]

    def test_leader_reads_stable_directly(self):
        fast = self.get_stat(stat.conn.cursor_next_raw_kv_batch_stable_fastpath)
        rows = self.read_table()
        self.assertEqual(rows, sorted(self.rows.items()))

        self.assertStatGreaterSoon(stat.conn.cursor_next_raw_kv_batch_stable_fastpath, fast)
        self.assertStatEqualSoon(stat.conn.cursor_next_raw_kv_batch_slow_ingest, 0)
        self.assertStatEqualSoon(stat.conn.cursor_next_raw_kv_batch_slow_truncates, 0)
        self.assertStatEqualSoon(stat.conn.cursor_next_raw_kv_batch_slow_blocked_key, 0)

    # A follower always merges with its ingest table, even when nothing has been written to it
    def test_follower_without_ingest_writes(self):
        self.conn.reconfigure('disaggregated=(role="follower")')

        slow = self.get_stat(stat.conn.cursor_next_raw_kv_batch_slow_ingest)
        rows = self.read_table()

        self.assertEqual(rows, sorted(self.rows.items()))
        # FIXME-WT-19358: Once ingest tables have a fast path, make sure we use it
        self.assertStatEqualSoon(stat.conn.cursor_next_raw_kv_batch_stable_fastpath, 0)
        self.assertStatGreaterSoon(stat.conn.cursor_next_raw_kv_batch_slow_ingest, slow)

    # Overwritten, removed and newly inserted keys all show up correctly
    def test_follower_merges_ingest(self):
        self.conn.reconfigure('disaggregated=(role="follower")')
        expected = dict(self.rows)
        cursor = self.session.open_cursor(self.uri)
        with self.transaction(commit_timestamp=20):
            for i in (10, 20):
                key = self.make_key(i)
                expected[key] = cursor[key] = f'ingest{i}'
            for i in (30, 40):
                key = self.make_key(i)
                cursor.set_key(key)
                self.assertEqual(cursor.remove(), 0)
                del expected[key]

            # Insert a couple of random ingest keys -- beginning, middle, end.
            for i in (1, 15, 2 * self.nrows + 1):
                key = self.make_key(i)
                expected[key] = cursor[key] = f'new{i}'
        cursor.close()

        fast = self.get_stat(stat.conn.cursor_next_raw_kv_batch_stable_fastpath)
        slow = self.get_stat(stat.conn.cursor_next_raw_kv_batch_slow_ingest)
        rows = self.read_table()
        self.assertEqual(rows, sorted(expected.items()))

        self.assertStatEqualSoon(stat.conn.cursor_next_raw_kv_batch_stable_fastpath, fast)
        self.assertStatGreaterSoon(stat.conn.cursor_next_raw_kv_batch_slow_ingest, slow)

    # Keys inside a truncated range are not returned
    def test_follower_truncate(self):
        self.conn.reconfigure('disaggregated=(role="follower")')
        inserted = self.get_stat(stat.conn.layered_truncate_list_entries_inserted)

        start, stop = self.make_key(100), self.make_key(200)
        begin = self.session.open_cursor(self.uri)
        end = self.session.open_cursor(self.uri)
        begin.set_key(start)
        end.set_key(stop)
        with self.transaction(commit_timestamp=20):
            self.session.truncate(None, begin, end, None)
        begin.close()
        end.close()

        self.assertStatGreaterSoon(stat.conn.layered_truncate_list_entries_inserted, inserted)

        expected = sorted((k, v) for k, v in self.rows.items() if not start <= k <= stop)
        fast = self.get_stat(stat.conn.cursor_next_raw_kv_batch_stable_fastpath)
        truncates = self.get_stat(stat.conn.cursor_next_raw_kv_batch_slow_truncates)
        rows = self.read_table()
        self.assertEqual(rows, expected)

        self.assertStatEqualSoon(stat.conn.cursor_next_raw_kv_batch_stable_fastpath, fast)
        self.assertStatGreaterSoon(stat.conn.cursor_next_raw_kv_batch_slow_truncates, truncates)

    # A cursor positioned on the leader cannot carry its position across a step-down, so the next batch
    # fails. After a reset the cursor returns the follower's rows, including writes made after
    # the step-down.
    def test_step_down_mid_walk(self):
        expected = dict(self.rows)
        slow_ingest = self.get_stat(stat.conn.cursor_next_raw_kv_batch_slow_ingest)
        cursor = self.session.open_cursor(self.uri)
        fast = self.get_stat(stat.conn.cursor_next_raw_kv_batch_stable_fastpath)
        rows = self.read_batch(cursor)
        self.assertGreater(len(rows), 0)
        self.assertEqual(rows, sorted(self.rows.items())[:len(rows)])
        self.assertStatGreaterSoon(stat.conn.cursor_next_raw_kv_batch_stable_fastpath, fast)

        self.conn.reconfigure('disaggregated=(role="follower")')
        write_session = self.conn.open_session('')
        write_cursor = write_session.open_cursor(self.uri)
        with self.transaction(session=write_session, commit_timestamp=20):
            ingest_key = self.make_key(300)
            expected[ingest_key] = write_cursor[ingest_key] = 'ingest300'

            new_key = self.make_key(301)
            expected[new_key] = write_cursor[new_key] = 'new301'
        write_cursor.close()
        write_session.close()

        self.assertRaisesException(wiredtiger.WiredTigerError,
            lambda: self.read_batch(cursor), '/conflict between concurrent operations/')

        cursor.reset()
        rows = [row for batch in self.read_batches(cursor) for row in batch]
        cursor.close()

        self.assertEqual(rows, sorted(expected.items()))
        self.assertStatGreaterSoon(stat.conn.cursor_next_raw_kv_batch_slow_ingest, slow_ingest)
