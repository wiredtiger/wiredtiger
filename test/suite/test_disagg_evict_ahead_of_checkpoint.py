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

import threading, time
import wttest
from helper_disagg import disagg_test_class, gen_disagg_storages
from wtscenario import make_scenarios
from wtthread import checkpoint_thread
from wiredtiger import stat

# test_disagg_evict_ahead_of_checkpoint.py
#   A page holding updates above the checkpoint timestamp cannot have those updates written, so the
#   eviction server normally passes over it. While a checkpoint has published its snapshot and has
#   not yet reached the tree, reconciling the page anyway produces the image the checkpoint would
#   write, so the work is not wasted and the checkpoint adopts it.
#
#   The checkpoint is stalled after publishing its snapshot. Updates written inside that window are
#   invisible to it, and the cache is small enough that the eviction server is walking trees. Under
#   those conditions the server should queue such pages rather than skip them.
@disagg_test_class
class test_disagg_evict_ahead_of_checkpoint(wttest.WiredTigerTestCase):
    ntables = 20
    nrows = 400
    value_size = 500

    # The dirty target is set below the footprint of the data so the eviction server is walking
    # trees for dirty candidates, which is the path under test: application-thread eviction takes a
    # different one. The triggers stay far above that footprint, because crossing one both pulls in
    # application threads and risks a cache-stuck panic while the checkpoint is stalled.
    conn_config_base = 'cache_size=50MB,statistics=(all),precise_checkpoint=true,' \
        'eviction_dirty_target=5,eviction_dirty_trigger=40,' \
        'eviction_updates_target=2,eviction_updates_trigger=30,' \
        'eviction=(threads_min=2,threads_max=2),' \
        'timing_stress_for_test=[checkpoint_slow],disaggregated=(role="leader"),'

    disagg_storages = gen_disagg_storages(disagg_only=True)
    scenarios = make_scenarios(disagg_storages)

    def conn_config(self):
        return self.conn_config_base

    def read_stat(self, stat_key):
        with wttest.open_cursor(self.session, "statistics:") as stat_cursor:
            return stat_cursor[stat_key][2]

    def uri(self, t):
        return f'layered:test_disagg_evict_ahead_{t}'

    def key(self, i):
        return f'key{i:08d}'

    def write_all(self, value, ts):
        for t in range(self.ntables):
            c = self.session.open_cursor(self.uri(t))
            for i in range(1, self.nrows + 1):
                self.session.begin_transaction()
                c[self.key(i)] = value
                self.session.commit_transaction(f'commit_timestamp={self.timestamp_str(ts)}')
            c.close()

    def test_evict_ahead_of_checkpoint(self):
        for t in range(self.ntables):
            self.session.create(self.uri(t),
                'key_format=S,value_format=S,leaf_page_max=8KB,internal_page_max=8KB')

        # Seed the trees and make the content stable, so the pages start out clean on disk.
        self.write_all("a" * self.value_size, 100)
        self.conn.set_timestamp(f'stable_timestamp={self.timestamp_str(100)}')
        self.session.checkpoint()

        # Dirty the pages with content the coming checkpoint can see, so they are not trivially
        # skipped when it reaches them.
        self.write_all("b" * self.value_size, 150)
        self.conn.set_timestamp(f'stable_timestamp={self.timestamp_str(150)}')

        queued_before = self.read_stat(stat.conn.eviction_server_pages_queued_ahead_of_checkpoint)
        snapshots_before = self.read_stat(stat.conn.checkpoint_snapshot_acquired)

        ckpt_done = threading.Event()
        ckpt_thread = checkpoint_thread(self.conn, ckpt_done, checkpoint_count_max=1)
        queued = queued_before
        try:
            ckpt_thread.start()

            # Wait for the checkpoint to publish its snapshot before writing content it cannot see.
            deadline = time.time() + 60
            while self.read_stat(stat.conn.checkpoint_snapshot_acquired) == snapshots_before:
                self.assertLess(time.time(), deadline,
                    'timed out waiting for the checkpoint to acquire its snapshot')
                time.sleep(0.1)

            # These updates commit after the snapshot was published, so the checkpoint cannot write
            # them. The pages holding them are the ones the eviction server used to pass over.
            self.write_all("c" * self.value_size, 200)

            # The eviction server runs on its own schedule, so poll rather than assert once. Every
            # tree the checkpoint has not yet reached is a candidate, so with this many tables the
            # count should move well before the deadline.
            deadline = time.time() + 60
            while queued == queued_before:
                self.assertLess(time.time(), deadline,
                    'timed out waiting for the eviction server to queue a page ahead of the '
                    'checkpoint')
                time.sleep(0.1)
                queued = self.read_stat(
                    stat.conn.eviction_server_pages_queued_ahead_of_checkpoint)
        finally:
            ckpt_done.set()
            ckpt_thread.join()

        self.assertGreater(queued, queued_before)

        # The reconciliation must be work the checkpoint actually adopted, otherwise the pages were
        # written for nothing.
        self.assertGreater(
            self.read_stat(stat.conn.checkpoint_pages_reconciliation_skipped_evict_snapshot), 0)

if __name__ == '__main__':
    wttest.run()
