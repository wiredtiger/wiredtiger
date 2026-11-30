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
from itertools import product
from helper import WiredTigerCursor, statistic_uri

# Test the cursor-level prefetch=(enabled) setting.
#
# Keep the connection default off: with default=true, internal sessions also pre-fetch and bump
# the connection-wide counters, breaking the == 0 checks.

class test_prefetch04(wttest.WiredTigerTestCase):
    conn_config = 'statistics=(all),cache_size=2GB,prefetch=(available=true,default=false)'
    ENABLED, DISABLED = 'prefetch=(enabled=true)', 'prefetch=(enabled=false)'

    def stat(self, key):
        with WiredTigerCursor(self.session, statistic_uri()) as c:
            return c[key][2]

    def populate(self, uri, colgroups=False, session=None):
        session = session if session is not None else self.session
        cfg = 'allocation_size=512,leaf_page_max=512,key_format=i,'
        if colgroups:
            session.create(uri, cfg + 'value_format=ii,columns=(k,v1,v2),colgroups=(c1,c2)')
            name = uri.split(':')[1]
            session.create(f'colgroup:{name}:c1', 'columns=(v1)')
            session.create(f'colgroup:{name}:c2', 'columns=(v2)')
        else:
            session.create(uri, cfg + 'value_format=i')
        c = session.open_cursor(uri)
        session.begin_transaction()
        for i in range(1, 10001):
            c[i] = (1, 2) if colgroups else 1
        session.commit_transaction()
        c.close()
        session.checkpoint()

    # Scan the whole table, returning the change in pre-fetch attempts and pages queued.
    def scan(self, session, uri, cursor_cfg, backward=False):
        attempts_before = self.stat(wiredtiger.stat.conn.prefetch_attempts)
        queued_before = self.stat(wiredtiger.stat.conn.prefetch_pages_queued)

        c = session.open_cursor(uri, None, cursor_cfg)
        step = c.prev if backward else c.next
        while step() == 0:
            pass
        c.close()

        return (self.stat(wiredtiger.stat.conn.prefetch_attempts) - attempts_before,
            self.stat(wiredtiger.stat.conn.prefetch_pages_queued) - queued_before)

    # The cursor's setting wins over the session's; an unset cursor inherits the session's.
    def test_precedence(self):
        uri = 'file:precedence'
        self.populate(uri)
        # Every combination of session setting, cursor setting and scan direction. An unset
        # session inherits the connection default, which is off here.
        for session_cfg, cursor_cfg, backward in product(
                (None, self.ENABLED, self.DISABLED), (None, self.ENABLED, self.DISABLED),
                (False, True)):
            # Reopen for a cold cache, so the scan reads from disk and can queue pages.
            self.reopen_conn('.', self.conn_config)
            session = self.conn.open_session(session_cfg)
            attempts, queued = self.scan(session, uri, cursor_cfg, backward)
            session.close()

            # An explicit disable wins at either level, otherwise an explicit enable does.
            if session_cfg == self.DISABLED or cursor_cfg == self.DISABLED:
                expect = False
            else:
                expect = session_cfg == self.ENABLED or cursor_cfg == self.ENABLED
            msg = f'session={session_cfg}, cursor={cursor_cfg}, backward={backward}'
            if expect:
                self.assertGreater(queued, 0, msg)
            else:
                self.assertEqual(attempts, 0, msg)

    # A cached cursor re-parses its setting on reuse, and an explicitly disabled session cannot
    # be re-enabled per cursor.
    def test_reuse(self):
        # (session reconfigure, cursor config, expect pre-fetch). The session starts unset, so
        # off via the connection default. Each step reuses the cursor the previous step cached
        # (populate caches the first), so a leaked enabled setting fails step 2 and a leaked
        # disabled setting fails step 5.
        steps = [
            (None,         self.ENABLED, True),   # Cursor beats a session that only defaulted off.
            (None,         None,         False),  # Unset inherits the session.
            (self.ENABLED, None,         True),   # Re-enable the session.
            (None,         self.DISABLED, False), # Cursor off beats session on.
            (None,         None,         True),   # Unset inherits the session again.
            (self.DISABLED, self.ENABLED, False), # Explicit session off beats cursor on.
            (None,         None,         False),  # Unset inherits the explicit off.
        ]
        tables = [
            ('file:reuse', False),
            ('table:reuse', False),
            ('table:reuse_cg', True),  # Column groups: never cached, so every open is fresh.
        ]
        for uri, colgroups in tables:
            # A fresh session per table, so each ladder starts with no pre-fetch setting.
            session = self.conn.open_session()
            self.populate(uri, colgroups, session)
            for step, (reconfigure, cursor_cfg, expect) in enumerate(steps):
                if reconfigure is not None:
                    session.reconfigure(reconfigure)
                reopens = self.stat(wiredtiger.stat.conn.cursor_reopen)
                attempts, _ = self.scan(session, uri, cursor_cfg)

                msg = f'{uri}: step {step} cursor={cursor_cfg}'
                if not colgroups:
                    self.assertGreater(self.stat(wiredtiger.stat.conn.cursor_reopen), reopens,
                        f'{msg}: cursor not reused from the cache')
                if expect:
                    self.assertGreater(attempts, 0, msg)
                else:
                    self.assertEqual(attempts, 0, msg)
            session.close()

    def assert_einval(self, fn, level):
        self.assertRaisesWithMessage(wiredtiger.WiredTigerError, fn,
            f'/pre-fetching cannot be enabled for the {level}/')

    # Enabling pre-fetch fails when it is unavailable, both at a fresh open and through the
    # cursor cache.
    def test_unavailable(self):
        uri = 'file:unavailable'
        self.reopen_conn('.', 'prefetch=(available=false,default=false)')
        self.assert_einval(lambda: self.conn.open_session(self.ENABLED), 'session')
        self.session.create(uri, 'key_format=i')

        self.assert_einval(lambda: self.session.open_cursor(uri, None, self.ENABLED), 'cursor')  # Fresh open.
        self.session.open_cursor(uri, None, self.DISABLED).close()   # Always allowed.
        self.session.open_cursor(uri, None, 'prefetch=(enabled=0)').close()   # Boolean form.
        self.session.open_cursor(uri).close()                   # Caches the cursor.
        self.assert_einval(lambda: self.session.open_cursor(uri, None, self.ENABLED), 'cursor')  # Cache reuse.

        # The cached cursor must still be usable, not leaked or half-initialised.
        c = self.session.open_cursor(uri)
        self.assertEqual(c.next(), wiredtiger.WT_NOTFOUND)
        c.close()
