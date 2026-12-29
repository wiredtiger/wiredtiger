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
# connection_api
# [END_TAGS]
#
# The connection's data handle hash array grows as tables are opened, up to its configured maximum.
# Every table stays reachable through it from new sessions, after drops, after a restart and while
# other threads open tables.

import wtthread
import wttest
from wiredtiger import stat

class test_dhandle_hash02(wttest.WiredTigerTestCase):
    conn_config = 'hash=(dhandle_buckets=64),statistics=(fast)'
    ntables = 500
    nthreads = 4
    uri = 'table:dhandle_hash02.'

    def get_stat(self, key):
        with wttest.open_cursor(self.session, 'statistics:') as stat_cursor:
            return stat_cursor[key][2]

    def create_tables(self, session, tables):
        for i in tables:
            session.create(self.uri + str(i), 'key_format=i,value_format=i')
            with wttest.open_cursor(session, self.uri + str(i)) as c:
                c[i] = i

    def check_tables(self, session, tables):
        for i in tables:
            with wttest.open_cursor(session, self.uri + str(i)) as c:
                self.assertEqual(c[i], i)

    def check_in_new_session(self, tables):
        session = self.conn.open_session()
        self.check_tables(session, tables)
        session.close()

    def test_dhandle_hash(self):
        self.create_tables(self.session, range(self.ntables))
        self.assertGreater(self.get_stat(stat.conn.buckets_dh), 64)
        self.check_in_new_session(range(self.ntables))

        for i in range(0, self.ntables, 2):
            self.dropUntilSuccess(self.session, self.uri + str(i))
        self.session.checkpoint()
        self.check_in_new_session(range(1, self.ntables, 2))

        self.reopen_conn()
        self.check_in_new_session(range(1, self.ntables, 2))

    def test_dhandle_hash_max(self):
        self.reopen_conn(
            config='hash=(dhandle_buckets=64,dhandle_buckets_max=128),statistics=(fast)')
        self.create_tables(self.session, range(self.ntables))
        self.assertEqual(self.get_stat(stat.conn.buckets_dh), 128)
        self.check_tables(self.session, range(self.ntables))
        self.check_in_new_session(range(self.ntables))

    @wttest.skip_for_hook(
        "disagg", "the hook publishes each create and advances the epoch, racing other threads",
        param="schema_epochs")
    def test_dhandle_hash_threads(self):
        errors = []

        def worker(tables):
            try:
                session = self.conn.open_session()
                self.create_tables(session, tables)
                self.check_tables(session, tables)
                session.close()
            except Exception as e:
                errors.append(e)

        threads = [wtthread.Thread(target=worker,
            args=(range(n, self.ntables, self.nthreads),)) for n in range(self.nthreads)]
        for t in threads:
            t.start()
        while any(t.is_alive() for t in threads):
            self.session.checkpoint()
        for t in threads:
            t.join()

        self.assertEqual(errors, [])
        self.assertGreater(self.get_stat(stat.conn.buckets_dh), 64)
        self.check_in_new_session(range(self.ntables))
