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

import random, wttest
from wiredtiger import stat
from helper_disagg import disagg_test_class, gen_disagg_storages
from helper_layered_stepdown import LayeredStepdownMixin
from wtscenario import make_scenarios

# test_layered_async_stepdown28.py
#    A random cursor in a transaction with no read timestamp that began on the leader samples only
#    its snapshot through every step-down phase, and while a newer checkpoint from another node
#    waits for the transaction to end. Once that checkpoint is adopted a new transaction samples
#    the other node's writes.
@disagg_test_class
class test_layered_async_stepdown28(LayeredStepdownMixin, wttest.WiredTigerTestCase):
    conn_base_config = 'statistics=(all),precise_checkpoint=true,'
    write_modes = [
        ('mirrored', dict(write_mirroring=True)),
        ('ingest_only', dict(write_mirroring=False)),
    ]
    sample_sizes = [
        ('whole_tree', dict(sample_size=0)),
        ('sampled', dict(sample_size=10)),
    ]
    disagg_storages = gen_disagg_storages(disagg_only=True)
    scenarios = make_scenarios(disagg_storages, write_modes, sample_sizes)

    def conn_config(self):
        return self.conn_base_config + \
            f'disaggregated=(stepdown_write_mirroring={str(self.write_mirroring).lower()},role="leader")'

    test_name = __qualname__
    uri = f'layered:{test_name}'
    table_config = 'key_format=S,value_format=S'
    pad = 'x' * 200
    samples = 200

    def conn_stat(self, which):
        cursor = self.session.open_cursor('statistics:', None, None)
        value = cursor[which][2]
        cursor.close()
        return value

    def open_random(self, session):
        return session.open_cursor(self.uri, None, f'next_random=true,next_random_seed={self.seed},' +
            f'next_random_sample_size={self.sample_size}')

    # Every sampled row must be a row of the model, with the model's value.
    def sample(self, cursor, model, phase):
        for _ in range(self.samples):
            self.assertEqual(cursor.next(), 0, f'{phase}, seed {self.seed}')
            key = cursor.get_key()
            self.assertIn(key, model, f'{phase}, seed {self.seed}')
            self.assertEqual(cursor.get_value(), model[key], f'{phase}, seed {self.seed}: {key}')

    def assert_adoption_deferred(self):
        self.assertLess(self.conn_stat(stat.conn.disagg_checkpoint_meta_lsn),
            self.conn_stat(stat.conn.disagg_checkpoint_delivered_lsn))

    def test_random_cursor_across_step_down(self):
        self.seed = random.randrange(1, 1 << 32)
        self.set_global_ts(1, 1)
        self.session.create(self.uri, self.table_config)
        keys = [f'k{i:04d}' for i in range(1000)]
        model = {k: 'base' + self.pad for k in keys}
        self.write_at(self.uri, model, 10)
        self.conn.set_timestamp('stable_timestamp=' + self.timestamp_str(10))
        self.session.checkpoint()

        rsession = self.conn.open_session()
        rcur = self.open_random(rsession)
        rsession.begin_transaction()
        self.sample(rcur, model, 'leader')
        snapshot = dict(model)

        # Below the cutoff, so the step-down checkpoint holds all of it.
        updates = {k: 'upd' + self.pad for k in keys[::2]}
        self.write_at(self.uri, updates, 15)
        inserts = {f'n{i:04d}': 'new' + self.pad for i in range(500)}
        self.write_at(self.uri, inserts, 16)
        removed = keys[1::10]
        self.remove_at(self.uri, removed, 17)
        model.update(updates)
        model.update(inserts)
        for k in removed:
            del model[k]

        self.sample(rcur, snapshot, 'after writes')
        self.set_step_down_ts(20)
        self.sample(rcur, snapshot, 'step-down timestamp set')
        self.complete_step_down(20)
        self.sample(rcur, snapshot, 'follower')

        # Another node takes over from the step-down checkpoint, writes and checkpoints.
        conn_b = self.wiredtiger_open('follower', self.extensionsConfig() + ',create,' +
            self.conn_base_config + 'disaggregated=(role="follower")')
        self.disagg_advance_checkpoint(conn_b, self.conn)
        conn_b.reconfigure('disaggregated=(role="leader")')
        session_b = conn_b.open_session('')
        cursor_b = session_b.open_cursor(self.uri, None, None)
        foreign = {k: 'from-b' + self.pad for k in keys[::3]}
        foreign.update({f'b{i:04d}': 'from-b' + self.pad for i in range(200)})
        session_b.begin_transaction()
        for k, v in foreign.items():
            cursor_b[k] = v
        session_b.commit_transaction('commit_timestamp=' + self.timestamp_str(30))
        cursor_b.close()
        conn_b.set_timestamp('stable_timestamp=' + self.timestamp_str(30))
        session_b.checkpoint()
        session_b.close()
        model.update(foreign)

        # Delivered while the reader is active: the reader's existing cursor and a cursor it opens
        # now both still sample its snapshot.
        deferred = self.conn_stat(stat.conn.disagg_checkpoint_defer)
        self.disagg_advance_checkpoint(self.conn, conn_b)
        self.assertGreater(self.conn_stat(stat.conn.disagg_checkpoint_defer), deferred)
        self.sample(rcur, snapshot, 'checkpoint deferred')
        rcur2 = self.open_random(rsession)
        self.sample(rcur2, snapshot, 'cursor opened while deferred')
        self.assert_adoption_deferred()
        rsession.rollback_transaction()
        rcur.close()
        rcur2.close()
        rsession.close()

        self.disagg_wait_for_adoption(self.conn)
        cursor = self.open_random(self.session)
        self.session.begin_transaction()
        self.sample(cursor, model, 'adopted')
        self.session.rollback_transaction()
        cursor.close()
        self.assertEqual(self.read_kvs_at(self.uri, 40), model)

        conn_b.reconfigure('disaggregated=(role="follower")')
        conn_b.close()
