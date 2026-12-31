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
# test_disagg_checkpoint_size24.py
#   The database size split into hot and cold tables. At every step the published hot and cold
#   sizes must add up to the published database size, and the cold size must equal the sum of the
#   cold tables' checkpoint sizes in the metadata.

import re, wttest
from wiredtiger import stat
from helper_disagg import DisaggSizeTestMixin, disagg_test_class

@disagg_test_class
class test_disagg_checkpoint_size24(DisaggSizeTestMixin, wttest.WiredTigerTestCase):

    conn_base_config = 'statistics=(all),disaggregated=(lose_all_my_data=true),'
    conn_config = conn_base_config + 'disaggregated=(role="leader")'
    conn_follow_config = conn_base_config + 'disaggregated=(role="follower")'

    hot_uri = "layered:hot_table"
    cold_uri = "layered:cold_table"
    hot_config = 'key_format=i,value_format=S'
    cold_config = 'key_format=i,value_format=S,disaggregated=(storage_tier=cold)'

    WT_DISAGG_CHECKPOINT_SIZE_BUFFER = 1024 * 1024

    ts = 0

    def populate(self, uri, rows=1000, session=None):
        session = session or self.session
        self.ts += 1
        cursor = session.open_cursor(uri)
        session.begin_transaction()
        for i in range(rows):
            cursor[i] = 'a' * 500
        session.commit_transaction('commit_timestamp=' + self.timestamp_str(self.ts))
        cursor.close()

    def setup_tables(self, hot_config=None):
        """Create and populate one hot and one cold table, checkpoint, and check the sizes."""
        self.session.create(self.hot_uri, hot_config or self.hot_config)
        self.session.create(self.cold_uri, self.cold_config)
        self.populate(self.hot_uri)
        self.populate(self.cold_uri)
        self.session.checkpoint()
        return self.check_tiers("populated")

    def check_tiers(self, label, conn=None, against_metadata=True):
        """The published and maintained tier sizes agree, add up, and match the metadata."""
        total, hot, cold = self.published_database_sizes(conn)
        self.pr(f"{label}: total={total}, hot={hot}, cold={cold}")
        self.assertIsNotNone(hot, f"{label}: the checkpoint must carry the hot size")
        self.assertIsNotNone(cold, f"{label}: the checkpoint must carry the cold size")
        self.assertEqual(hot + cold, total, f"{label}: hot {hot} + cold {cold} != total {total}")
        self.assertGreaterEqual(hot, self.WT_DISAGG_CHECKPOINT_SIZE_BUFFER, label)
        if against_metadata:
            self.assertEqual(cold, self.metadata_database_size(conn, cold_only=True),
                f"{label}: the cold size must equal the cold tables' checkpoint sizes")
        self.assertEqual(self.database_size_stats(conn), (total, hot, cold),
            f"{label}: the statistics must match the published sizes")
        self.assertEqual(
          self.get_conn_stat(stat.conn.disagg_database_size_tiers_mismatch, conn), 0, label)
        return total, hot, cold

    def tiers_derived(self, conn):
        return self.get_conn_stat(stat.conn.disagg_database_size_tiers_derived, conn)

    def open_follower(self):
        return self.wiredtiger_open(
            'follower', self.extensionsConfig() + ',create,' + self.conn_follow_config)

    def checkpoint_meta(self, strip=False):
        """The newest checkpoint, optionally as written by a release that does not track tiers."""
        (meta, lsn) = self.disagg_get_checkpoint_install()
        if strip:
            meta = re.sub(r',database_size_(hot|cold)=\d+', '', meta)
        return meta, lsn

    def deliver(self, conn, meta, lsn):
        conn.reconfigure(f'disaggregated=(checkpoint_meta="{meta}",checkpoint_lsn={lsn})')
        self.disagg_wait_for_adoption(conn)

    def step_up(self, conn, meta, lsn):
        self.conn.reconfigure('disaggregated=(role="follower")')
        conn.reconfigure(
          f'disaggregated=(checkpoint_meta="{meta}",checkpoint_lsn={lsn},role="leader")')

    # Cold tables count as cold, everything else, including the checkpoint size buffer, as hot. A
    # cold table dropped before its first checkpoint contributes nothing, the keys are appended
    # after the existing ones, and a database size fix recomputes the same sizes.
    def test_leader_accounting(self):
        self.session.create(self.hot_uri, self.hot_config)
        self.session.create(self.cold_uri, self.cold_config)
        self.session.create("layered:never_checkpointed", self.cold_config)
        self.session.drop("layered:never_checkpointed")
        self.session.checkpoint()
        _, hot_empty, cold_empty = self.check_tiers("empty tables")

        self.populate(self.hot_uri)
        self.session.checkpoint()
        _, hot, cold = self.check_tiers("hot data")
        self.assertGreater(hot, hot_empty)
        self.assertEqual(cold, cold_empty)

        self.populate(self.cold_uri)
        self.session.checkpoint()
        sizes = self.check_tiers("cold data")
        self.assertGreater(sizes[2], cold)

        self.assertRegex(self.disagg_get_complete_checkpoint_meta(),
            r'^metadata_lsn=\d+,metadata_checksum=[0-9a-f]+,database_size=\d+,version=\d+,' +
            r'compatible_version=\d+,database_size_hot=\d+,database_size_cold=\d+$')

        self.session.checkpoint('debug=(database_size_fix=true)')
        self.assertEqual(self.check_tiers("after fix"), sizes)

    # A drop takes the table's size out of the tier it was in, including when its name is taken by
    # a table in the other tier before the checkpoint processes the removal.
    def test_drop_and_recreate_in_other_tier(self):
        self.setup_tables()

        self.session.drop(self.cold_uri)
        self.session.checkpoint()
        self.assertEqual(self.check_tiers("cold dropped")[2], 0)

        self.session.drop(self.hot_uri)
        self.session.create(self.hot_uri, self.cold_config)
        self.populate(self.hot_uri)
        self.session.checkpoint()
        self.assertGreater(self.check_tiers("hot name reused as cold")[2], 0)

        self.session.drop(self.hot_uri)
        self.session.checkpoint()
        self.session.checkpoint()
        total, hot, cold = self.check_tiers("everything dropped")
        self.assertEqual((hot, cold), (total, 0))

    # A drop that fails because the table is in use must not take its size out of either tier.
    def test_failed_drop(self):
        cold_before = self.setup_tables()[2]

        busy_session = self.conn.open_session()
        busy_cursor = busy_session.open_cursor(self.cold_uri)
        for i in range(3):
            self.populate(self.hot_uri, rows=20)
            self.assertTrue(self.raisesBusy(lambda: self.session.drop(self.cold_uri, None)))
            self.session.checkpoint()
            self.assertEqual(self.check_tiers(f"failed drop {i}")[2], cold_before)
        busy_cursor.close()
        busy_session.close()

        self.session.drop(self.cold_uri, None)
        self.session.checkpoint()
        self.assertEqual(self.check_tiers("drop succeeded")[2], 0)

    # A follower uses the published sizes on every pickup, then keeps maintaining them as leader.
    def test_follower_uses_published_tiers(self):
        self.setup_tables()
        conn_follow = self.open_follower()
        try:
            for step in range(3):
                leader = self.check_tiers(f"leader step {step}")
                self.deliver(conn_follow, *self.checkpoint_meta())
                self.assertEqual(self.database_size_stats(conn_follow), leader)
                self.populate(self.cold_uri if step % 2 else self.hot_uri, rows=500)
                self.session.checkpoint()
            self.assertEqual(self.tiers_derived(conn_follow), 0)

            self.step_up(conn_follow, *self.checkpoint_meta())
            session_follow = conn_follow.open_session('')
            self.populate(self.cold_uri, rows=2000, session=session_follow)
            session_follow.checkpoint()
            self.check_tiers("new leader", conn_follow)
            session_follow.close()
        finally:
            conn_follow.close()

    # A checkpoint from a release that does not track the tier sizes carries only the database size.
    # A follower derives the sizes from the checkpoint's own metadata at every such pickup: drops
    # and growth between pickups are reflected, tier-like text in app_metadata does not count, nor
    # does a cold table local to the follower. On step-up it publishes the sizes without a manual
    # step.
    def test_old_format_pickups(self):
        extra_cold = "layered:cold_extra"
        self.setup_tables(hot_config=self.hot_config + ',app_metadata="storage_tier=cold"')
        self.session.create(extra_cold, self.cold_config)
        self.populate(extra_cold)
        self.session.checkpoint()

        conn_follow = self.open_follower()
        try:
            session_follow = conn_follow.open_session('')
            session_follow.create("table:follower_local", self.cold_config)
            self.populate("table:follower_local", rows=200, session=session_follow)
            session_follow.checkpoint()

            for step in range(4):
                leader = self.check_tiers(f"leader step {step}")
                self.deliver(conn_follow, *self.checkpoint_meta(strip=True))
                self.assertEqual(self.database_size_stats(conn_follow), leader, f"step {step}")
                self.assertEqual(self.tiers_derived(conn_follow), step + 1)
                if step == 0:
                    self.session.drop(extra_cold)
                elif step == 1:
                    self.populate(self.cold_uri, rows=3000)
                elif step == 2:
                    # A table must be checkpointed before it can be dropped.
                    self.session.checkpoint()
                    self.session.drop(self.cold_uri)
                    self.session.create(extra_cold + "2", self.cold_config)
                    self.populate(extra_cold + "2")
                self.session.checkpoint()

            self.step_up(conn_follow, *self.checkpoint_meta(strip=True))
            self.populate(self.hot_uri, rows=50, session=session_follow)
            session_follow.checkpoint()
            # The new leader's local metadata still lists tables the old leader dropped, so only
            # the published sizes are checked here.
            self.check_tiers("new leader on an old-format checkpoint", conn_follow,
                against_metadata=False)
            session_follow.close()
        finally:
            conn_follow.close()

    # Published sizes that do not add up to the database size are not trusted, and derived.
    def test_published_tiers_do_not_add_up(self):
        leader = self.setup_tables()
        conn_follow = self.open_follower()
        try:
            meta, lsn = self.checkpoint_meta()
            meta = re.sub(r'database_size_hot=\d+', f'database_size_hot={leader[1] + 7}', meta)
            with self.expectedStdoutPattern('do not add up to its database size'):
                self.deliver(conn_follow, meta, lsn)
            self.assertEqual(self.database_size_stats(conn_follow), leader)
            self.assertEqual(self.tiers_derived(conn_follow), 1)
        finally:
            conn_follow.close()

    # A database size too small to hold the cold tables leaves only the buffer as hot.
    def test_derived_cold_exceeds_database_size(self):
        self.setup_tables()
        conn_follow = self.open_follower()
        try:
            small = self.WT_DISAGG_CHECKPOINT_SIZE_BUFFER + 10
            meta, lsn = self.checkpoint_meta(strip=True)
            meta = re.sub(r'database_size=\d+', f'database_size={small}', meta)
            with self.expectedStderrPattern('leaves less than the checkpoint size buffer'):
                self.deliver(conn_follow, meta, lsn)
            self.assertEqual(self.database_size_stats(conn_follow),
                (small, self.WT_DISAGG_CHECKPOINT_SIZE_BUFFER, 10))
        finally:
            conn_follow.close()

    # A database size fix reports the drift it corrects: from the starting buffer on a database that
    # was never checkpointed, and from drifted sizes adopted with a checkpoint.
    def test_database_size_fix_reports_drift(self):
        self.session.create(self.cold_uri, self.cold_config)
        self.populate(self.cold_uri)
        with self.expectedStdoutPattern('corrected drift: database size 1048576 -> '):
            self.session.checkpoint('debug=(database_size_fix=true)')
        self.check_tiers("fixed new database")

        self.session.create(self.hot_uri, self.hot_config)
        self.populate(self.hot_uri)
        self.session.checkpoint()
        total, hot, _ = self.check_tiers("leader")

        conn_follow = self.open_follower()
        try:
            # Adopt sizes that add up but are 4096 bytes too high, then step up and fix them.
            meta, lsn = self.checkpoint_meta()
            meta = re.sub(r'database_size=\d+', f'database_size={total + 4096}', meta)
            meta = re.sub(r'database_size_hot=\d+', f'database_size_hot={hot + 4096}', meta)
            self.step_up(conn_follow, meta, lsn)
            session_follow = conn_follow.open_session('')
            with self.expectedStdoutPattern(f'corrected drift: database size {total + 4096} -> ' +
              f'{total}, hot {hot + 4096} -> {hot}'):
                session_follow.checkpoint('debug=(database_size_fix=true)')
            self.check_tiers("after fix", conn_follow)
            session_follow.close()
        finally:
            conn_follow.close()

if __name__ == "__main__":
    wttest.run()
