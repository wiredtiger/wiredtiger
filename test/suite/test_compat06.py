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

import time
import wttest
from concurrent.futures import ThreadPoolExecutor
from wiredtiger import stat
from wtdataset import SimpleDataSet
from wtscenario import make_scenarios

class test_compat06(wttest.WiredTigerTestCase):
    """An upgrade or downgrade waits for a checkpoint instead of rejecting it as active work."""

    conn_config = 'statistics=(all)'
    scenarios = make_scenarios([
        ('upgrade', dict(initial_release='2.6', new_release='3.0')),
        ('downgrade', dict(initial_release='3.0', new_release='2.6')),
    ], [
        ('checkpoint', dict(with_checkpoint=True)),
        ('no_checkpoint', dict(with_checkpoint=False)),
    ])

    def checkpoint(self):
        session = self.conn.open_session()
        try:
            return session.checkpoint()
        finally:
            session.close()

    def test_reconfigure_compatibility(self):
        self.conn.reconfigure('compatibility=(release="%s")' % self.initial_release)
        SimpleDataSet(self, 'table:compat06', 100, key_format='S').populate()
        config = 'compatibility=(release="%s")' % self.new_release

        if not self.with_checkpoint:
            self.assertEqual(self.conn.reconfigure(config), 0)
            return

        # Keep a checkpoint in progress while requesting a compatibility change.
        self.conn.reconfigure('timing_stress_for_test=[checkpoint_slow]')
        generation = self.get_stat(stat.conn.checkpoint_generation)
        with ThreadPoolExecutor(max_workers=1) as executor:
            checkpoint = executor.submit(self.checkpoint)
            try:
                deadline = time.monotonic() + 60
                while (self.get_stat(stat.conn.checkpoint_generation) == generation or
                       self.get_stat(stat.conn.checkpoint_snapshot_acquired) == 0 or
                       self.get_stat(stat.conn.checkpoint_prep_running) != 0):
                    self.assertLess(time.monotonic(), deadline,
                        'checkpoint did not acquire its snapshot in time')
                    if checkpoint.done():
                        checkpoint.result()
                        self.fail('checkpoint finished before the compatibility change')
                    time.sleep(0.01)

                self.assertFalse(checkpoint.done(),
                    'checkpoint finished before the compatibility change')
                self.assertEqual(self.conn.reconfigure(config), 0)
                self.assertEqual(self.get_stat(stat.conn.checkpoint_state), 0,
                    'compatibility changed before the checkpoint finished')
            finally:
                self.assertEqual(checkpoint.result(timeout=60), 0)
                self.conn.reconfigure('timing_stress_for_test=[]')
