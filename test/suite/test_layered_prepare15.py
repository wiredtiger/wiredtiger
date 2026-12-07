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

# Setup shared by the tests of a prepared transaction that is open while the node steps down.
class prepare_across_step_down(LayeredStepdownMixin):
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

    # Leave a prepared update to the key open in the returned session.
    def prepare(self):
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
        return prepare_session

    def resolve(self, session):
        if self.commit:
            session.commit_transaction(
                'commit_timestamp=' + self.timestamp_str(self.resolve_ts) +
                ',durable_timestamp=' + self.timestamp_str(self.resolve_ts))
        else:
            session.rollback_transaction(
                'rollback_timestamp=' + self.timestamp_str(self.resolve_ts))
        session.close()

    def expected_after_resolve(self):
        return self.new_value if self.commit else self.old_value

    def check_value(self, expected):
        self.assertEqual(self.read_kvs_at(self.uri, self.resolve_ts + 10), {self.key: expected})

    # Checkpoint the resolution so the table can be verified at teardown.
    def checkpoint_resolution(self):
        self.set_global_ts(10, self.resolve_ts)
        self.session.checkpoint()

    # Step up and check that the resolved prepared update is not found again.
    def check_step_up_finds_no_prepared(self):
        self.conn.reconfigure('disaggregated=(role="leader")')
        discover = self.session.open_cursor('prepared_discover:')
        self.assertEqual(discover.next(), wiredtiger.WT_NOTFOUND)
        discover.close()
        self.check_value(self.expected_after_resolve())
        self.checkpoint_resolution()

# A prepared transaction that is still open when the node demotes to follower is resolved by its
# owner afterwards. The resolution must be visible to the follower's readers, and a later step-up
# must not find the prepared update again.
@disagg_test_class
class test_layered_prepare15(prepare_across_step_down, wttest.WiredTigerTestCase):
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

    # Leave a prepared update to the key open in the returned session and demote the node.
    def prepare_and_step_down(self):
        prepare_session = self.prepare()
        if self.async_step_down:
            self.set_step_down_ts(self.step_down_ts)
            self.complete_step_down(self.step_down_ts)
        else:
            self.set_global_ts(10, self.step_down_ts)
            self.session.checkpoint()
            self.conn.reconfigure('disaggregated=(role="follower")')
        return prepare_session

    def resolve_after_step_down(self, prepare_session):
        # With preserve_prepared the owner must supply a rollback timestamp. A rejected rollback
        # leaves the transaction prepared.
        if self.preserve_prepared and not self.commit:
            with self.expectedStderrPattern('rollback_timestamp is required'):
                self.assertRaisesException(wiredtiger.WiredTigerError,
                    lambda: prepare_session.rollback_transaction())
        self.resolve(prepare_session)

    def test_resolution_visible_to_follower_readers(self):
        prepare_session = self.prepare_and_step_down()
        self.resolve_after_step_down(prepare_session)
        self.check_value(self.expected_after_resolve())

    def test_step_up_finds_no_prepared_after_resolution(self):
        prepare_session = self.prepare_and_step_down()
        self.resolve_after_step_down(prepare_session)
        self.check_step_up_finds_no_prepared()

    # Closing the owning session without resolving does not record an outcome. With
    # preserve_prepared a later step-up finds the prepared update again, to be claimed and
    # resolved; without it the update is gone.
    def test_step_up_finds_prepare_of_closed_session(self):
        prepare_session = self.prepare_and_step_down()
        prepare_session.close()

        self.conn.reconfigure('disaggregated=(role="leader")')
        discover = self.session.open_cursor('prepared_discover:')
        if self.preserve_prepared:
            self.assertEqual(discover.next(), 0)
            self.assertEqual(discover.get_key(), 1)
            claim_session = self.conn.open_session()
            claim_session.begin_transaction('claim_prepared_id=' + self.prepared_id_str(1))
            self.assertEqual(discover.next(), wiredtiger.WT_NOTFOUND)
            discover.close()
            self.resolve(claim_session)
            self.check_value(self.expected_after_resolve())
        else:
            self.assertEqual(discover.next(), wiredtiger.WT_NOTFOUND)
            discover.close()
            self.check_value(self.old_value)
        self.checkpoint_resolution()

# A prepared transaction that began before the step-down timestamp was set is resolved after it,
# while the node is still the leader. A later step-up must not find the prepared update again.
@disagg_test_class
class test_layered_prepare15_window(prepare_across_step_down, wttest.WiredTigerTestCase):
    disagg_storages = gen_disagg_storages(disagg_only=True)
    resolutions = [
        ('commit', dict(commit=True)),
        ('rollback', dict(commit=False)),
    ]
    preserve = [
        ('preserve_prepared', dict(preserve_prepared=True)),
        ('no_preserve_prepared', dict(preserve_prepared=False)),
    ]
    scenarios = make_scenarios(disagg_storages, resolutions, preserve)

    def test_step_up_finds_no_prepared_after_resolution(self):
        prepare_session = self.prepare()
        self.set_step_down_ts(self.step_down_ts)
        self.resolve(prepare_session)
        self.complete_step_down(self.step_down_ts)
        self.check_step_up_finds_no_prepared()

if __name__ == '__main__':
    wttest.run()
