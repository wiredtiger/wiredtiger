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
#
# [TEST_TAGS]
# session_api
# [END_TAGS]
#
# A session that caches more data handles than its hash array has buckets must still find each of
# them, after drops, checkpoints and a reopen of the session, and after the session discards most of
# its handles once the connection closes them as idle.

import time
import wttest
from wiredtiger import stat

class test_dhandle_hash01(wttest.WiredTigerTestCase):
    conn_config = 'hash=(dhandle_buckets=64)'
    ntables = 500
    uri = 'table:dhandle_hash01.'

    sweep_timeout = 60

    def check_tables(self, tables):
        for i in tables:
            with wttest.open_cursor(self.session, self.uri + str(i)) as c:
                self.assertEqual(c[i], i)

    def create_tables(self):
        for i in range(self.ntables):
            self.session.create(self.uri + str(i), 'key_format=i,value_format=i')
            with wttest.open_cursor(self.session, self.uri + str(i)) as c:
                c[i] = i

    def test_dhandle_hash(self):
        self.create_tables()
        self.check_tables(range(self.ntables))

        for i in range(0, self.ntables, 2):
            self.dropUntilSuccess(self.session, self.uri + str(i))
        self.session.checkpoint()
        self.check_tables(range(1, self.ntables, 2))

        self.session.close()
        self.session = self.setUpSessionOpen(self.conn)
        self.check_tables(range(1, self.ntables, 2))

    def discarded_handles(self):
        with wttest.open_cursor(self.session, 'statistics:') as stat_cursor:
            return stat_cursor[stat.conn.dh_session_handles][2]

    def test_dhandle_hash_sweep(self):
        self.reopen_conn(config='hash=(dhandle_buckets=64),statistics=(fast),' +
            'file_manager=(close_handle_minimum=0,close_idle_time=1,close_scan_interval=1)')
        self.create_tables()
        self.session.checkpoint()

        # Each table has a table handle and a file handle in the session's cache.
        deadline = time.time() + self.sweep_timeout
        while self.discarded_handles() < 2 * self.ntables:
            self.assertLess(time.time(), deadline,
                'the session did not discard the idle handles in time')
            time.sleep(0.5)
            self.session.reset()
        self.check_tables(range(self.ntables))
