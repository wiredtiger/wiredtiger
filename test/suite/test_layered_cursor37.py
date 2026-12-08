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


from contextlib import closing
import threading, time, wiredtiger, wttest
from wiredtiger import stat
from helper_disagg import disagg_test_class, gen_disagg_storages
from wtscenario import make_scenarios

# A positioned follower walk notices a commit, a prepare, or a prepared transaction's commit whose
# updates became visible to its new snapshot before the snapshot generation advanced.
@disagg_test_class
class test_layered_cursor37(wttest.WiredTigerTestCase):
    conn_config = 'disaggregated=(role="leader")'
    uri = 'layered:test_layered_cursor37'

    disagg_storages = gen_disagg_storages(disagg_only=True)
    directions = [
        ('forward', dict(forward=True, visited=[100, 300, 340], inserted=345)),
        ('backward', dict(forward=False, visited=[600, 400, 360], inserted=355)),
    ]
    # The racing transaction commits an insert, prepares a remove, or commits an insert it prepared
    # before the walk started; the last is only visible to a reader ignoring prepared updates.
    resolutions = [
        ('commit', dict(prepare=False, prepared_commit=False)),
        ('prepare', dict(prepare=True, prepared_commit=False)),
        ('prepared_commit', dict(prepare=False, prepared_commit=True)),
    ]
    scenarios = make_scenarios(disagg_storages, directions, resolutions)

    def write(self, session, keys, ts):
        with closing(session.open_cursor(self.uri)) as cursor:
            with self.transaction(session=session, commit_timestamp=ts):
                for key in keys:
                    cursor[key] = 'value'

    def prepare_insert(self, session):
        with closing(session.open_cursor(self.uri)) as cursor:
            session.begin_transaction()
            cursor[self.inserted] = 'value'
        session.prepare_transaction('prepare_timestamp=' + self.timestamp_str(30) +
                                    ',prepared_id=' + self.prepared_id_str(1))

    # Resolve the racing transaction. With the timing stress enabled its updates become visible,
    # then it waits before advancing the snapshot generation.
    def race(self, session):
        try:
            if self.prepared_commit:
                session.commit_transaction('commit_timestamp=' + self.timestamp_str(30) +
                                           ',durable_timestamp=' + self.timestamp_str(30))
                return
            with closing(session.open_cursor(self.uri)) as cursor:
                session.begin_transaction()
                if self.prepare:
                    cursor.set_key(350)
                    self.assertEqual(cursor.remove(), 0)
                    session.prepare_transaction('prepare_timestamp=' + self.timestamp_str(30) +
                                                ',prepared_id=' + self.prepared_id_str(1))
                else:
                    cursor[self.inserted] = 'value'
                    session.commit_transaction('commit_timestamp=' + self.timestamp_str(30))
        except Exception as e:
            self.race_error = e

    # Search for the racing transaction's update with a fresh snapshot: a prepare conflict or a hit
    # means it has become visible.
    def race_visible(self, session, cursor):
        session.begin_transaction(self.txn_config)
        try:
            cursor.set_key(350 if self.prepare else self.inserted)
            try:
                return cursor.search() == 0 and not self.prepare
            except wiredtiger.WiredTigerError as e:
                self.assertIn('conflict with a prepared update', str(e))
                return True
        finally:
            session.rollback_transaction()

    # Wait until a fresh snapshot sees the racing transaction's updates.
    def wait_for_race(self, session):
        deadline = time.time() + 60
        with closing(session.open_cursor(self.uri)) as cursor:
            while not self.race_visible(session, cursor):
                self.assertLess(time.time(), deadline,
                    'racing transaction never became visible: ' + str(self.race_error))
                time.sleep(0.001)

    def test_snapshot_races_generation(self):
        conn_follow = self.wiredtiger_open('follower', self.extensionsConfig() +
                                           ',create,statistics=(all),disaggregated=(role="follower")')
        session_follow = conn_follow.open_session()
        for session in (self.session, session_follow):
            session.create(self.uri, 'key_format=i,value_format=S')
        self.write(self.session, [300, 340, 350, 360, 400], 10)
        self.conn.set_timestamp('stable_timestamp=' + self.timestamp_str(10))
        self.session.checkpoint()
        self.disagg_advance_checkpoint(conn_follow)
        self.write(session_follow, [100, 600], 20)

        race_session = conn_follow.open_session()
        probe_session = conn_follow.open_session()
        self.race_error = None
        self.txn_config = 'ignore_prepare=true' if self.prepared_commit else None
        if self.prepared_commit:
            self.prepare_insert(race_session)
        with closing(session_follow.open_cursor(self.uri)) as cursor:
            step = cursor.next if self.forward else cursor.prev
            session_follow.begin_transaction(self.txn_config)
            for key in self.visited:
                self.assertEqual(step(), 0)
                self.assertEqual(cursor.get_key(), key)

            # A read-only commit leaves the cursor positioned, and the next step builds a new
            # snapshot, either for the autocommit step or for a new transaction.
            session_follow.commit_transaction()
            if self.prepared_commit:
                session_follow.begin_transaction(self.txn_config)

            conn_follow.reconfigure('timing_stress_for_test=[txn_snapshot_gen_delay]')
            racer = threading.Thread(target=self.race, args=(race_session,))
            racer.start()
            try:
                # Step while the racing updates are visible to a new snapshot but the snapshot
                # generation has not advanced yet.
                self.wait_for_race(probe_session)
                if self.prepare:
                    self.assertRaisesException(wiredtiger.WiredTigerError, step,
                                               '/conflict with a prepared update/')
                else:
                    self.assertEqual(step(), 0)
                    self.assertEqual(cursor.get_key(), self.inserted)
            finally:
                racer.join()
            conn_follow.reconfigure('timing_stress_for_test=[]')
            self.assertIsNone(self.race_error)

            # A snapshot built while the racing transaction was between making its updates visible
            # and advancing the snapshot generation is rebuilt. A prepared transaction's commit
            # makes its updates visible earlier, outside that window.
            if not self.prepared_commit:
                with closing(session_follow.open_cursor('statistics:')) as stat_cursor:
                    self.assertGreater(stat_cursor[stat.conn.txn_snapshot_publish_retry][2], 0)

            if self.prepare:
                race_session.rollback_transaction()
            self.assertEqual(step(), 0)
            self.assertEqual(cursor.get_key(), 350)
            if self.prepared_commit:
                session_follow.rollback_transaction()
