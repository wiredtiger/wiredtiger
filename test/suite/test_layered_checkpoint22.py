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

import wiredtiger, wttest
from helper_disagg import disagg_test_class, gen_disagg_storages
from wtscenario import make_scenarios

# test_layered_checkpoint22.py
#    Checkpoint pickup after step-down, with a checkpoint that failed to open.
@disagg_test_class
class test_layered_checkpoint22(wttest.WiredTigerTestCase):
    test_name = __qualname__
    scenarios = make_scenarios(gen_disagg_storages(disagg_only = True))
    conn_config = 'disaggregated=(role="leader")'
    ts = 1

    def put_and_checkpoint(self, conn):
        session = conn.open_session()
        c = session.open_cursor(self.uri)
        session.begin_transaction()
        self.ts += 1
        c[str(self.ts)] = 'v'
        session.commit_transaction('commit_timestamp=' + self.timestamp_str(self.ts))
        c.close()
        conn.set_timestamp('stable_timestamp=' + self.timestamp_str(self.ts))
        session.checkpoint()
        session.close()

    def ckpt_name(self, n):
        return f'file:{self.test_name}.wt_stable/WiredTigerCheckpoint.{n}'

    def test_prune_after_step_down(self):
        self.uri = f'layered:{self.test_name}'
        internal = 'debug=(allow_internal_access=true)'
        self.ignoreStderrPatternIfExists('WiredTigerCheckpoint|not found')
        self.session.create(self.uri, 'key_format=S,value_format=S,block_manager=disagg')

        # While leader: open checkpoint 1, then supersede it.
        self.put_and_checkpoint(self.conn)
        session = self.conn.open_session(internal)
        session.open_cursor(self.ckpt_name(1)).close()
        self.put_and_checkpoint(self.conn)

        conn2 = self.wiredtiger_open('follower', self.extensionsConfig() +
            ',create,disaggregated=(role="follower")')
        self.disagg_advance_checkpoint(conn2)
        self.disagg_switch_follower_and_leader(conn2)

        # First pickup as follower, with a reader on checkpoint 1.
        reader = self.conn.open_session(internal)
        rc = reader.open_cursor(self.ckpt_name(1))
        self.put_and_checkpoint(conn2)
        self.disagg_advance_checkpoint(self.conn, conn2)

        # Checkpoint 2 is superseded, so opening it fails.
        self.assertRaisesException(wiredtiger.WiredTigerError,
            lambda: session.open_cursor(self.ckpt_name(2)))
        rc.close()

        # Picking up the next checkpoint must succeed.
        self.put_and_checkpoint(conn2)
        self.disagg_advance_checkpoint(self.conn, conn2)
        reader.close()
        session.close()
        conn2.close()
        self.ignoreStdoutPatternIfExists('Picking up the same checkpoint again')
