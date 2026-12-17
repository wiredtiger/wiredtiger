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

# test_compact17
# Run compaction while a concurrent split instantiates a child page address. Compaction reads an
# on-page child address and installs a rewritten one without holding the parent page lock, so a
# split of the parent can instantiate the address in between. The timing stress failpoint holds
# that window open; the copy the split installed must not be lost, which sanitizer builds check
# for at close. Functional correctness of the data is checked here.
class test_compact17(wttest.WiredTigerTestCase):
    uri = 'table:test_compact17'
    create_params = ('key_format=S,value_format=S,allocation_size=4KB,leaf_page_max=4KB,'
      'internal_page_max=1MB')
    conn_config = 'cache_size=100MB,timing_stress_for_test=[failpoint_compact_replace_addr]'
    reopen_config = 'cache_size=2MB,timing_stress_for_test=[failpoint_compact_replace_addr]'

    table_numkv = 40000
    remove_numkv = 24000
    split_key = 32000
    split_value_size = 2000
    # Grow and evict leaves repeatedly so splits overlap the windows compaction uses to replace
    # addresses.
    split_rounds = 10
    split_updates = 60

    def key_str(self, i):
        return 'key%08d' % i

    def subkey_str(self, round_num, i):
        return 'key%08d.%02d%04d' % (self.split_key, round_num, i)

    def compact_worker(self):
        self.session.compact(self.uri, 'free_space_target=1MB')

    def split_worker(self, errors):
        big_value = 'b' * self.split_value_size
        try:
            for round_num in range(self.split_rounds):
                session = self.conn.open_session()
                cursor = session.open_cursor(self.uri, None, 'debug=(release_evict=true)')
                # Each round inserts new keys into the same leaf's key range, growing it and
                # forcing splits into the root when the leaf is evicted.
                for i in range(self.split_updates * (round_num + 1)):
                    cursor.set_key(self.subkey_str(round_num, i))
                    cursor.set_value(big_value)
                    cursor.insert()
                cursor.set_key(self.subkey_str(round_num, 0))
                cursor.search()
                cursor.reset()
                cursor.close()
                session.close()
        except Exception as ex:
            errors.append(ex)

    def test_compact17(self):
        # Build a two-level tree whose root holds thousands of leaves, then free the first part of
        # the file so compaction wants to move the remaining blocks.
        self.session.create(self.uri, self.create_params)
        cursor = self.session.open_cursor(self.uri, None)
        value = 'a' * 500
        for i in range(self.table_numkv):
            cursor.set_key(self.key_str(i))
            cursor.set_value(value)
            cursor.insert()
        cursor.close()
        self.session.checkpoint()

        cursor = self.session.open_cursor(self.uri, None)
        for i in range(self.remove_numkv):
            cursor.set_key(self.key_str(i))
            cursor.remove()
        cursor.close()
        self.session.checkpoint()
        self.session.checkpoint('force=true')

        # Shrink the cache so the root exceeds the in-memory page limit and splits when a grown
        # leaf is evicted into it.
        self.reopen_conn(config=self.reopen_config)

        errors = []
        worker = threading.Thread(target=self.split_worker, args=(errors,))
        worker.start()
        self.compact_worker()
        worker.join()

        # The worker must have run to completion without errors.
        self.assertEqual(errors, [])

        # Check the data survived the race: all remaining keys are present and readable.
        inserted = self.split_updates * self.split_rounds * (self.split_rounds + 1) // 2
        count = 0
        cursor = self.session.open_cursor(self.uri, None)
        for key, value in cursor:
            self.assertEqual(value[0], 'a' if '.' not in key else 'b')
            count += 1
        cursor.close()
        self.assertEqual(count, self.table_numkv - self.remove_numkv + inserted)
