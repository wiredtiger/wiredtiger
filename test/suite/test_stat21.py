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

import threading
import wttest
from wiredtiger import stat

# The root entry count reported by a cache walk stays valid while the root gains children.
@wttest.skip_for_hook("disagg", "the hook cannot find the test case from a worker thread")
class test_stat21(wttest.WiredTigerTestCase):
    # The timing stress delays the cache walk while it reads the root's entry count.
    conn_config = 'cache_size=1GB,statistics=(cache_walk,fast),' + \
        'timing_stress_for_test=[cache_stat_root_index]'
    uri = 'file:test_stat21'
    value = 'a' * 500
    nwalks = 20

    def insert_rows(self, done):
        try:
            session = self.conn.open_session()
            cursor = session.open_cursor(self.uri)
            while not done.is_set():
                cursor[f'{self.nrows:010}'] = self.value
                self.nrows += 1
            cursor.close()
            session.close()
        except Exception as e:
            self.insert_error = e

    def root_entries(self):
        cursor = self.session.open_cursor('statistics:' + self.uri)
        entries = cursor[stat.dsrc.cache_state_root_entries][2]
        cursor.close()
        return entries

    def test_root_entries_during_splits(self):
        # Small pages make appended rows split leaf pages into the root continuously.
        self.session.create(self.uri,
            'key_format=S,value_format=S,leaf_page_max=4KB,memory_page_max=32KB')
        self.nrows = 0
        self.insert_error = None

        done = threading.Event()
        inserter = threading.Thread(target=self.insert_rows, args=(done,))
        inserter.start()
        try:
            entries = [self.root_entries() for _ in range(self.nwalks)]
        finally:
            done.set()
            inserter.join()
        self.assertIsNone(self.insert_error)

        # Every leaf page holds at least one row, so the root cannot have more children than rows.
        for e in entries:
            self.assertLessEqual(e, self.nrows, f'root entries {entries} with {self.nrows} rows')

        # The root's children changed while the statistics were being read.
        self.assertGreater(len(set(entries)), 1, f'root entries {entries}')
