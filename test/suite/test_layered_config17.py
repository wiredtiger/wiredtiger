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

#
# test_layered_config17.py
#   metadata:create for a layered table reports the file configuration the
#   table was created with. The layered entry holds no file settings, so
#   the metadata cursor folds in the constituent's configuration: the stable
#   constituent when it exists, else the configuration derived from ingest.

import re
import wiredtiger
from helper_disagg import DisaggSchemaEpochMixin
from helper_disagg import disagg_test_class, gen_disagg_storages
from wtscenario import make_scenarios
from wttest import WiredTigerTestCase, open_cursor

@disagg_test_class
class test_layered_config17(WiredTigerTestCase, DisaggSchemaEpochMixin):
    conn_config = 'disaggregated=(role="leader")'

    # A non-default value for a setting the layered entry does not hold.
    base_config = 'key_format=S,value_format=S,split_pct=88'

    uri_scenarios = [
        ('layered', dict(prefix='layered:', config=base_config)),
        ('table', dict(prefix='table:', config=base_config + ',block_manager=disagg,type=layered')),
    ]

    # A follower create leaves the stable constituent missing.
    role_scenarios = [
        ('leader', dict(follower=False)),
        ('follower', dict(follower=True)),
    ]

    disagg_storages = gen_disagg_storages(disagg_only=True)
    scenarios = make_scenarios(disagg_storages, uri_scenarios, role_scenarios)

    def assert_setting(self, config, setting):
        self.assertRegex(config, f'(^|,){re.escape(setting)}(,|$)')

    def test_layered_config17(self):
        name = 'test_layered_config17'
        uri = self.prefix + name
        stable_uri = f'file:{name}.wt_stable'

        if self.follower:
            self.step_down()
        self.session.create(uri, self.config)

        with open_cursor(self.session, 'metadata:') as cursor:
            cursor.set_key(stable_uri)
            expected = wiredtiger.WT_NOTFOUND if self.follower else 0
            self.assertEqual(cursor.search(), expected)

        keys = [uri, 'layered:' + name] if self.prefix == 'table:' else [uri]
        with open_cursor(self.session, 'metadata:create') as cursor:
            for key in keys:
                config = cursor[key]
                self.assert_setting(config, 'split_pct=88')
                self.assert_setting(config, 'block_manager=disagg')
                self.assert_setting(config, 'log=(enabled=false)')
            if self.prefix == 'table:':
                self.assert_setting(cursor[uri], 'type=layered')
