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

# A prepared transaction that is still open when the node demotes to follower is resolved by its
# owner afterwards. The resolution must be visible to the follower's readers, and until then the
# prepared key must conflict with follower readers and writers.
@disagg_test_class
class test_layered_prepare15(LayeredStepdownMixin, wttest.WiredTigerTestCase):
    disagg_storages = gen_disagg_storages(disagg_only=True)
    step_downs = [
        ('blocking', dict(async_step_down=False)),
        ('async', dict(async_step_down=True)),
    ]
    resolutions = [
        ('commit', dict(commit=True)),
        ('rollback', dict(commit=False)),
    ]
    preserve = [
        ('preserve_prepared', dict(preserve_prepared=True)),
        ('no_preserve_prepared', dict(preserve_prepared=False)),
    ]
    scenarios = make_scenarios(disagg_storages, step_downs, resolutions, preserve)

    uri = 'layered:test_layered_prepare15'
    key = 'key'
    old_value = 'old'
    new_value = 'new'
    prepare_ts = 20
    step_down_ts = 25
    resolve_ts = 30

    def conn_config(self):
        return 'statistics=(all),precise_checkpoint=true,' + \
            f'preserve_prepared={str(self.preserve_prepared).lower()},' + \
            'disaggregated=(role="leader")'

    # Leave a prepared update to the key open in the returned session and demote the node.
    def prepare_and_step_down(self):
        self.set_global_ts(1, 1)
        self.session.create(self.uri, 'key_format=S,value_format=S')
        self.write_at(self.uri, {self.key: self.old_value}, 10)
        self.set_global_ts(10, 10)
        self.session.checkpoint()

        prepare_session = self.conn.open_session()
        cursor = prepare_session.open_cursor(self.uri)
        prepare_session.begin_transaction()
        cursor[self.key] = self.new_value
        cursor.close()
        prepare_session.prepare_transaction('prepare_timestamp=' + self.timestamp_str(self.prepare_ts) +
            ',prepared_id=' + self.prepared_id_str(1))

        if self.async_step_down:
            self.set_step_down_ts(self.step_down_ts)
            self.complete_step_down(self.step_down_ts)
        else:
            self.set_global_ts(10, self.step_down_ts)
            self.session.checkpoint()
            self.conn.reconfigure('disaggregated=(role="follower")')
        return prepare_session

    def resolve(self, prepare_session):
        if self.commit:
            prepare_session.commit_transaction(
                'commit_timestamp=' + self.timestamp_str(self.resolve_ts) +
                ',durable_timestamp=' + self.timestamp_str(self.resolve_ts))
        else:
            prepare_session.rollback_transaction(
                'rollback_timestamp=' + self.timestamp_str(self.resolve_ts))
        prepare_session.close()

    def expected_after_resolve(self):
        return self.new_value if self.commit else self.old_value

    def test_resolution_visible_to_follower_readers(self):
        prepare_session = self.prepare_and_step_down()
        self.resolve(prepare_session)
        self.assertEqual(self.read_kvs_at(self.uri, self.resolve_ts + 10),
            {self.key: self.expected_after_resolve()})

    def test_unresolved_prepare_conflicts_with_follower_reader(self):
        prepare_session = self.prepare_and_step_down()
        reader_session = self.conn.open_session()
        cursor = reader_session.open_cursor(self.uri)
        reader_session.begin_transaction('read_timestamp=' + self.timestamp_str(self.resolve_ts - 1))
        cursor.set_key(self.key)
        try:
            self.assertRaisesException(wiredtiger.WiredTigerError, cursor.search,
                wiredtiger.wiredtiger_strerror(wiredtiger.WT_PREPARE_CONFLICT))
        finally:
            reader_session.rollback_transaction()
            cursor.close()
            reader_session.close()
            self.resolve(prepare_session)

    def test_unresolved_prepare_conflicts_with_follower_writer(self):
        prepare_session = self.prepare_and_step_down()
        writer_session = self.conn.open_session()
        cursor = writer_session.open_cursor(self.uri)
        writer_session.begin_transaction()
        cursor.set_key(self.key)
        cursor.set_value('follower-write')
        try:
            self.expect_rollback(cursor.update)
        finally:
            writer_session.rollback_transaction()
            cursor.close()
            writer_session.close()
            self.resolve(prepare_session)

    # The prepared update must not come back as an unowned prepare when the node steps up again.
    def test_step_up_finds_no_prepared_after_resolution(self):
        prepare_session = self.prepare_and_step_down()
        self.resolve(prepare_session)

        self.conn.reconfigure('disaggregated=(role="leader")')
        discover = self.session.open_cursor('prepared_discover:')
        self.assertEqual(discover.next(), wiredtiger.WT_NOTFOUND)
        discover.close()
        self.assertEqual(self.read_kvs_at(self.uri, self.resolve_ts + 10),
            {self.key: self.expected_after_resolve()})

if __name__ == '__main__':
    wttest.run()
