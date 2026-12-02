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

# A walk continuing after a write through another cursor in its transaction, or after a search,
# reports a prepare conflict only once the prepared key is the next result. A readable key in the
# other constituent that comes first is returned before the conflict, and a prepared key behind
# the walk is never reported.
@disagg_test_class
class test_layered_async_stepdown27(LayeredStepdownMixin, wttest.WiredTigerTestCase):
    conn_config = 'statistics=(all),precise_checkpoint=true,' \
        'debug_mode=(disagg_stepdown_prepare=true),' \
        'disaggregated=(role="leader",stepdown_write_mirroring=false)'

    directions = [
        ('next', dict(forward=True)),
        ('prev', dict(forward=False)),
    ]
    blocked_constituents = [
        ('stable_blocked', dict(stable_blocked=True)),
        ('ingest_blocked', dict(stable_blocked=False)),
    ]
    entries = [
        ('write', dict(entry='write')),
        ('search', dict(entry='search')),
        ('search_near', dict(entry='search_near')),
    ]
    # Ahead: the prepared key lies beyond the other constituent's next key. Behind: the prepared
    # key precedes the key the walk continues from, so the walk never reaches it.
    layouts = [
        ('ahead', dict(ahead=True)),
        ('behind', dict(ahead=False)),
    ]
    resolutions = [
        ('commit', dict(commit=True)),
        ('rollback', dict(commit=False)),
    ]
    bounds = [
        ('unbounded', dict(bounded=False)),
        ('bounded', dict(bounded=True)),
    ]
    # Whether the walk's own transaction writes a key between the last returned key and the blocked
    # one while blocked. As with a btree cursor blocked there, that key is behind the walk's
    # position, so continuing does not return it.
    blocked_writes = [
        ('no_blocked_write', dict(write_while_blocked=False)),
        ('blocked_write', dict(write_while_blocked=True)),
    ]
    # A walk from the start conflicts on a prepared key behind the continuation point before it
    # gets there, so the behind layout only follows a search. A prepare on stable, written before
    # the step-down timestamp, is resolved by rollback. A search_near that misses ingest conflicts
    # on its own when ingest holds the prepared key, so search_near only enters on stable blocks.
    scenarios = make_scenarios(gen_disagg_storages(disagg_only=True), directions,
        blocked_constituents, entries, layouts, resolutions, bounds, blocked_writes,
        include=lambda _, s: (s['ahead'] or (s['entry'] != 'write' and not s['commit'])) and
            (not s['bounded'] or (s['ahead'] and s['entry'] == 'write')) and
            not (s['stable_blocked'] and s['commit']) and
            (s['stable_blocked'] or s['entry'] != 'search_near') and
            (not s['write_while_blocked'] or (s['ahead'] and not s['bounded'])))

    test_name = __qualname__
    uri = f'layered:{test_name}'

    def early_setup(self):
        # Scenario copies must not share teardown actions bound to another test instance.
        self.teardown_actions = []

    # Ranks are in walk order, so the same layout serves both directions.
    def key(self, rank):
        return f'key{rank if self.forward else 100 - rank:02}'

    def step(self, cursor):
        try:
            ret = cursor.next() if self.forward else cursor.prev()
        except wiredtiger.WiredTigerError as e:
            self.assertIn(wiredtiger.wiredtiger_strerror(wiredtiger.WT_PREPARE_CONFLICT), str(e))
            return 'conflict'
        if ret == wiredtiger.WT_NOTFOUND:
            return 'notfound'
        self.assertEqual(ret, 0)
        return (cursor.get_key(), cursor.get_value())

    def test_continue_past_repositioning_conflict(self):
        blocked_value = 'stable' if self.stable_blocked else 'ingest'
        other_value = 'ingest' if self.stable_blocked else 'stable'
        prepared_rank = 80 if self.ahead else 20
        blocked = {self.key(r): blocked_value for r in ((10, 20, 80, 90) if self.ahead else (10, 20))}
        other = {self.key(r): other_value for r in (30, 50)}

        self.set_global_ts(1, 1)
        self.session.create(self.uri, 'key_format=S,value_format=S')
        self.write_at(self.uri, blocked if self.stable_blocked else other, 10)
        self.set_global_ts(1, 10)

        # A transaction writes stable if it begins before the step-down timestamp, ingest after.
        prepare_session = self.conn.open_session()
        prepare_cursor = prepare_session.open_cursor(self.uri)
        def prepare(prepare_ts):
            prepare_session.begin_transaction()
            prepare_cursor[self.key(prepared_rank)] = 'prepared'
            prepare_session.prepare_transaction('prepare_timestamp=' + self.timestamp_str(prepare_ts))
        if self.stable_blocked:
            prepare(12)
        self.set_step_down_ts(15)
        self.write_at(self.uri, other if self.stable_blocked else blocked, 20)
        if not self.stable_blocked:
            prepare(30)

        resolved = False
        def resolve():
            nonlocal resolved
            if self.commit:
                prepare_session.commit_transaction(
                    'commit_timestamp=' + self.timestamp_str(32) +
                    ',durable_timestamp=' + self.timestamp_str(32))
            else:
                prepare_session.rollback_transaction()
            prepare_cursor.close()
            prepare_session.close()
            resolved = True

        cursor = self.session.open_cursor(self.uri)
        if self.bounded:
            # Exclude the last blocked-constituent key, so the walk must honor the bounds.
            cursor.set_key(self.key(85))
            cursor.bound('bound=upper' if self.forward else 'bound=lower')
        self.session.begin_transaction('read_timestamp=' + self.timestamp_str(35))
        try:
            if self.entry == 'write':
                for rank, value in ((10, blocked_value), (20, blocked_value), (30, other_value)):
                    self.assertEqual(self.step(cursor), (self.key(rank), value))
                # Write a key the walk has already passed.
                writer = self.session.open_cursor(self.uri)
                writer[self.key(1)] = 'written'
                writer.close()
            else:
                cursor.set_key(self.key(30))
                if self.entry == 'search':
                    self.assertEqual(cursor.search(), 0)
                else:
                    self.assertEqual(cursor.search_near(), 0)
                self.assertEqual((cursor.get_key(), cursor.get_value()),
                    (self.key(30), other_value))

            actual = []
            while True:
                outcome = self.step(cursor)
                actual.append(outcome)
                if outcome == 'notfound':
                    break
                if outcome == 'conflict':
                    self.assertFalse(resolved, 'the walk conflicted again after resolution')
                    # Retrying before resolution reports the conflict again rather than skipping.
                    self.assertEqual(self.step(cursor), 'conflict')
                    if self.write_while_blocked:
                        writer = self.session.open_cursor(self.uri)
                        writer[self.key(60)] = 'written'
                        writer.close()
                        self.assertEqual(self.step(cursor), 'conflict')
                    # The walk keeps its position across the conflict, so bounds cannot be set.
                    cursor.set_key(self.key(60))
                    self.assertRaisesWithMessage(wiredtiger.WiredTigerError,
                        lambda: cursor.bound('bound=upper' if self.forward else 'bound=lower'),
                        '/setting bounds on a positioned cursor/')
                    resolve()

            expected = [(self.key(50), other_value)]
            if self.ahead:
                expected.append('conflict')
                expected.append((self.key(80), 'prepared' if self.commit else blocked_value))
                if not self.bounded:
                    expected.append((self.key(90), blocked_value))
            expected.append('notfound')
            self.assertEqual(actual, expected)

            if self.write_while_blocked:
                # The write is visible to the transaction; the walk had passed its position.
                probe = self.session.open_cursor(self.uri)
                probe.set_key(self.key(60))
                self.assertEqual(probe.search(), 0)
                self.assertEqual(probe.get_value(), 'written')
                probe.close()
        finally:
            self.session.rollback_transaction()
            cursor.close()
            if not resolved:
                resolve()

if __name__ == '__main__':
    wttest.run()
