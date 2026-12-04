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

import wttest
from helper_disagg import disagg_test_class, gen_disagg_storages
from wtscenario import make_scenarios

# A follower truncates a range while other writes to it commit at or before the truncate. After
# step-up, the leader must read the same data as the follower, at every timestamp.
@disagg_test_class
class test_layered_stepup20(wttest.WiredTigerTestCase):
    uri = 'layered:test_layered_stepup20'
    truncate_ts = 30
    read_ts = (15, 25, 30, 35, 45, None)

    disagg_storages = gen_disagg_storages(disagg_only=True)
    workloads = [
        # Insert after the truncate, in the same transaction.
        ('insert_after_truncate', dict(insert='after')),
        # Insert from another transaction, at the truncate timestamp.
        ('same_ts_other_txn', dict(insert='same_ts')),
        # Insert from a concurrent transaction the truncate can't see, committed before it.
        ('unseen_concurrent', dict(insert='unseen')),
        # Insert before the truncate, in the same transaction. The truncate removes it.
        ('insert_before_truncate', dict(insert='before')),
    ]
    scenarios = make_scenarios(disagg_storages, workloads)

    conn_config = 'disaggregated=(role="leader")'

    def commit(self, session, ts):
        session.commit_transaction('commit_timestamp=' + self.timestamp_str(ts))

    def put(self, key, value, ts):
        c = self.session.open_cursor(self.uri)
        self.session.begin_transaction()
        c[key] = value
        self.commit(self.session, ts)
        c.close()

    def truncate(self, session):
        start = session.open_cursor(self.uri)
        stop = session.open_cursor(self.uri)
        start.set_key('a')
        stop.set_key('m')
        session.truncate(None, start, stop, None)
        start.close()
        stop.close()

    def view(self, ts):
        if ts is not None:
            self.session.begin_transaction('read_timestamp=' + self.timestamp_str(ts))
        c = self.session.open_cursor(self.uri)
        rows = {k: v for k, v in c}
        c.close()
        if ts is not None:
            self.session.rollback_transaction()
        return rows

    def views(self):
        return {ts: self.view(ts) for ts in self.read_ts}

    def test_stepup_truncate(self):
        self.session.create(self.uri, 'key_format=S,value_format=S')
        self.conn.set_timestamp('oldest_timestamp=' + self.timestamp_str(1))

        # Stable rows: one in the range, one in the range and rewritten later, one outside.
        c = self.session.open_cursor(self.uri)
        self.session.begin_transaction()
        c['f'] = 'stable'
        c['k'] = 'stable'
        c['zz'] = 'stable'
        self.commit(self.session, 5)
        c.close()
        self.conn.set_timestamp('stable_timestamp=' + self.timestamp_str(5))
        self.session.checkpoint()

        self.conn.reconfigure('disaggregated=(role="follower")')

        # Keys on both sides of the insert, so the truncate range covers it.
        self.put('b', 'prior', 10)
        self.put('d', 'prior', 20)

        c = self.session.open_cursor(self.uri)
        if self.insert == 'unseen':
            other = self.conn.open_session()
            oc = other.open_cursor(self.uri)
            other.begin_transaction()
            oc['c'] = 'new'
        self.session.begin_transaction()
        if self.insert == 'before':
            c['c'] = 'new'
        self.truncate(self.session)
        if self.insert == 'after':
            c['c'] = 'new'
        self.commit(self.session, self.truncate_ts)
        if self.insert == 'unseen':
            self.commit(other, self.truncate_ts - 5)
            other.close()
        c.close()
        if self.insert == 'same_ts':
            self.put('c', 'new', self.truncate_ts)
        self.put('k', 'later', 40)

        expected = {'k': 'later', 'zz': 'stable'}
        if self.insert != 'before':
            expected['c'] = 'new'
        follower = self.views()
        self.assertEqual(follower[None], expected)

        self.conn.set_timestamp('stable_timestamp=' + self.timestamp_str(50))
        self.conn.reconfigure('disaggregated=(role="leader")')
        self.assertEqual(self.views(), follower)
        self.session.checkpoint()
        self.assertEqual(self.views(), follower)
        self.reopen_conn()
        self.assertEqual(self.views(), follower)
