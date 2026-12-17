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

# Check that follower verification detects stripped stable settings in shared
# metadata and succeeds when those settings are preserved.

import wiredtiger
import wttest
from helper_disagg import disagg_test_class, gen_disagg_storages
from wtscenario import make_scenarios

@disagg_test_class
class test_disagg_stable_config(wttest.WiredTigerTestCase):
    table_name = __qualname__
    uri = f"layered:{table_name}"

    block_manager_scenarios = [
        ("default", {"block_manager": "block_manager=default,"}),
        ("missing", {"block_manager": ""}),
    ]

    disagg_storages = gen_disagg_storages(disagg_only=True)
    scenarios = make_scenarios(disagg_storages, block_manager_scenarios)
    conn_config = 'disaggregated=(role="leader")'

    def setUp(self):
        super().setUp()
        self.session.create(self.uri, "key_format=S,value_format=S")
        self.conn.set_timestamp("stable_timestamp=" + self.timestamp_str(10))
        self.session.checkpoint()

    def test_persisted_bad_config_fails(self):
        """Verification reports an error when persisted stable settings are stripped."""
        shared_uri = "file:WiredTigerShared.wt_stable"
        stable_uri = f"file:{self.table_name}.wt_stable"

        # Strip a required stable setting.
        self.session.reconfigure('debug=(allow_internal_access=true)')
        with wttest.open_cursor(self.session, shared_uri) as c:
            stripped_cfg = c[stable_uri].replace("block_manager=disagg,", self.block_manager)
            c[stable_uri] = stripped_cfg
        self.session.checkpoint()

        # Verify should fail due to the stripped config.
        self.reopen_disagg_conn('disaggregated=(role="follower"),')
        expected_msg = f'/Stable settings for "{stable_uri}" stripped/'
        self.assertRaisesWithMessage(
            wiredtiger.WiredTigerError,
            lambda: self.session.verify(self.uri), expected_msg
        )

    def test_healthy_config_verifies(self):
        """Verification succeeds when persisted stable settings are preserved."""
        # Without stripping settings, call verify().
        self.reopen_disagg_conn('disaggregated=(role="follower"),')
        self.assertEqual(self.session.verify(self.uri), 0)
