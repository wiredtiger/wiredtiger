#!/usr/bin/env python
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

import threading, time
import wttest

# Test that a transaction asking for a new snapshot while another transaction is committing sees
# every commit that is already visible to other readers.
class test_txn_snapshot_release01(wttest.WiredTigerTestCase):
    uri = 'table:txn_snapshot_release01'
    conn_config = 'timing_stress_for_test=[transaction_id_release_delay]'
    iterations = 20

    def ts(self, t):
        return self.timestamp_str(t)

    def start_commit(self, session, commit_ts):
        result = {}
        def commit():
            try:
                session.commit_transaction('commit_timestamp=' + self.ts(commit_ts))
            except Exception as e:
                result['error'] = e
        thread = threading.Thread(target=commit)
        thread.start()
        return thread, result

    # A checkpoint must contain a commit at or below its stable timestamp, even when the commit
    # finishes while the checkpoint starts.
    def test_checkpoint_includes_concurrent_commit(self):
        self.session.create(self.uri, 'key_format=i,value_format=S')
        self.conn.set_timestamp('oldest_timestamp=' + self.ts(1))
        self.conn.set_timestamp('stable_timestamp=' + self.ts(1))

        writer = self.conn.open_session()
        cursor = writer.open_cursor(self.uri)
        for i in range(1, self.iterations + 1):
            commit_ts = i + 1
            writer.begin_transaction()
            cursor[i] = 'value'
            thread, result = self.start_commit(writer, commit_ts)
            # Let the commit pass its stable timestamp check before stable moves to it.
            time.sleep(0.005)
            self.conn.set_timestamp('stable_timestamp=' + self.ts(commit_ts))
            self.session.checkpoint()
            thread.join()
            self.assertNotIn('error', result, str(result))

            ckpt_cursor = self.session.open_cursor(self.uri, None, 'checkpoint=WiredTigerCheckpoint')
            ckpt_cursor.set_key(i)
            self.assertEqual(ckpt_cursor.search(), 0,
                'checkpoint is missing a commit at its stable timestamp, iteration ' + str(i))
            ckpt_cursor.close()

    # A transaction that holds a snapshot and sets a read timestamp must see a commit that a new
    # transaction can already see.
    def test_read_timestamp_refresh_sees_visible_commit(self):
        self.session.create(self.uri, 'key_format=i,value_format=S')
        self.conn.set_timestamp('oldest_timestamp=' + self.ts(1))

        slow = self.conn.open_session()
        slow_cursor = slow.open_cursor(self.uri)
        later = self.conn.open_session()
        later_cursor = later.open_cursor(self.uri)
        reader = self.conn.open_session()
        reader_cursor = reader.open_cursor(self.uri)
        probe = self.conn.open_session()
        probe_cursor = probe.open_cursor(self.uri)

        in_window = 0
        for i in range(1, 2 * self.iterations + 1):
            slow_ts = 2 * i
            later_ts = 2 * i + 1
            slow.begin_transaction()
            slow_cursor[slow_ts] = 'slow'

            # A later commit finishes first.
            later.begin_transaction()
            later_cursor[later_ts] = 'later'
            later.commit_transaction('commit_timestamp=' + self.ts(later_ts))

            # The reader's snapshot includes the slow transaction as running.
            reader.begin_transaction()
            thread, result = self.start_commit(slow, slow_ts)

            # Wait until a new transaction can see the slow commit.
            deadline = time.time() + 10
            while True:
                probe.begin_transaction()
                probe_cursor.set_key(slow_ts)
                visible = probe_cursor.search() == 0
                probe.rollback_transaction()
                if visible:
                    break
                self.assertLess(time.time(), deadline, 'the slow commit never became visible')
            if thread.is_alive():
                in_window += 1

            reader.timestamp_transaction('read_timestamp=' + self.ts(later_ts))
            reader_cursor.set_key(slow_ts)
            found = reader_cursor.search()
            reader.rollback_transaction()
            thread.join()
            self.assertNotIn('error', result, str(result))
            self.assertEqual(found, 0,
                'reader missed a commit visible to a new transaction, iteration ' + str(i))
        self.assertGreater(in_window, 0, 'no iteration probed during the commit')
