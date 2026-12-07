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
import wiredtiger, wttest
from helper_disagg import disagg_test_class, gen_disagg_storages
from helper_layered_stepdown import LayeredStepdownMixin
from wtscenario import make_scenarios

# test_layered_async_stepdown27.py
#    A write after the step-down timestamp is set conflicts with an uncommitted write from a
#    transaction that began earlier, whatever the cursor's overwrite setting and the write mirroring
#    mode.
@disagg_test_class
class test_layered_async_stepdown27(LayeredStepdownMixin, wttest.WiredTigerTestCase):
    test_name = __qualname__
    conn_base_config = \
        'statistics=(all),statistics_log=(wait=1,json=true,on_close=true),precise_checkpoint=true,'
    write_modes = [
        ('mirrored', dict(write_mirroring=True)),
        ('ingest_only', dict(write_mirroring=False)),
    ]
    overwrite_modes = [
        ('overwrite', dict(overwrite=True)),
        ('no_overwrite', dict(overwrite=False)),
    ]
    ops = [
        ('insert', dict(op='insert')),
        ('update', dict(op='update')),
        ('modify', dict(op='modify')),
        ('remove', dict(op='remove')),
    ]
    def conn_config(self):
        return self.conn_base_config + \
            f'disaggregated=(stepdown_write_mirroring={str(self.write_mirroring).lower()},role="leader")'

    disagg_storages = gen_disagg_storages(disagg_only=True)
    scenarios = make_scenarios(disagg_storages, write_modes, overwrite_modes, ops)

    uri = f'layered:{test_name}'

    def do_write(self, cursor, key):
        cursor.set_key(key)
        if self.op == 'remove':
            return cursor.remove()
        if self.op == 'modify':
            return cursor.modify([wiredtiger.Modify('new', 0, 3)])
        cursor.set_value('new')
        return cursor.update() if self.op == 'update' else cursor.insert()

    def test_conflict_with_earlier_transaction(self):
        self.set_global_ts(1, 1)
        self.session.create(self.uri, 'key_format=S,value_format=S')
        self.write_at(self.uri, {'k': 'base'}, 10)

        # An older transaction holds an uncommitted update on the key. It began before the
        # step-down timestamp is set, so it writes the stable table.
        older = self.conn.open_session()
        older_cursor = older.open_cursor(self.uri, None, None)
        older.begin_transaction()
        older_cursor['k'] = 'older'

        self.set_step_down_ts(20)

        # A newer transaction writes ingest, and must still see the conflict held on stable.
        cursor = self.session.open_cursor(
            self.uri, None, 'overwrite=' + str(self.overwrite).lower())
        self.session.begin_transaction()
        if self.op == 'insert' and not self.overwrite:
            # The key exists, so a duplicate is reported first.
            self.assertRaisesException(wiredtiger.WiredTigerError,
                lambda: self.do_write(cursor, 'k'),
                wiredtiger.wiredtiger_strerror(wiredtiger.WT_DUPLICATE_KEY))
        else:
            self.expect_conflict_rollback(lambda: self.do_write(cursor, 'k'))
        self.session.rollback_transaction()
        cursor.close()

        older.rollback_transaction()
        older.close()

        # With the conflict gone the same write succeeds.
        cursor = self.session.open_cursor(
            self.uri, None, 'overwrite=' + str(self.overwrite).lower())
        self.session.begin_transaction()
        if self.op == 'insert' and not self.overwrite:
            self.assertRaisesException(wiredtiger.WiredTigerError,
                lambda: self.do_write(cursor, 'k'),
                wiredtiger.wiredtiger_strerror(wiredtiger.WT_DUPLICATE_KEY))
            self.session.rollback_transaction()
        else:
            self.assertEqual(self.do_write(cursor, 'k'), 0)
            self.session.commit_transaction('commit_timestamp=' + self.timestamp_str(30))
        cursor.close()
        self.complete_step_down(20)

    # The key is only an uncommitted insert on stable: nothing is committed or in ingest.
    def test_conflict_with_earlier_uncommitted_insert(self):
        self.set_global_ts(1, 1)
        self.session.create(self.uri, 'key_format=S,value_format=S')
        self.write_at(self.uri, {'other': 'base'}, 10)

        older = self.conn.open_session()
        older_cursor = older.open_cursor(self.uri, None, None)
        older.begin_transaction()
        older_cursor['new'] = 'older'

        self.set_step_down_ts(20)

        cursor = self.session.open_cursor(
            self.uri, None, 'overwrite=' + str(self.overwrite).lower())
        self.session.begin_transaction()
        self.expect_conflict_rollback(lambda: self.do_write(cursor, 'new'))
        self.session.rollback_transaction()
        cursor.close()

        older.rollback_transaction()
        older.close()
        self.assertEqual(self.read_keys_at(self.ingest_uri(self.uri), 40), set())
        self.complete_step_down(20)
