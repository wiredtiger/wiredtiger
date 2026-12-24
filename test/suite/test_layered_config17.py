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
from helper import WiredTigerCursor
from helper_disagg import disagg_test_class, DisaggSchemaEpochMixin, gen_disagg_storages
from wtscenario import make_scenarios

# Yield the top-level settings of a configuration string.
def config_items(config):
    depth, quoted, start = 0, False, 0
    for pos, char in enumerate(config + ','):
        if char == '"':
            quoted = not quoted
        elif not quoted and char in '([':
            depth += 1
        elif not quoted and char in ')]':
            depth -= 1
        elif not quoted and depth == 0 and char == ',':
            name, _, value = config[start:pos].partition('=')
            yield name, value
            start = pos + 1

# Return the settings of a configuration string, naming a setting in a category by its path. The
# application's metadata is a value, whatever it looks like.
def config_settings(config, category=''):
    settings = {}
    for name, value in config_items(config):
        if name != 'app_metadata' and value.startswith('(') and '=' in value:
            settings.update(config_settings(value[1:-1], f'{category}{name}.'))
        else:
            settings[category + name] = value
    return settings

# Return the configuration string that gives settings their values, the reverse of config_settings.
def settings_config(settings):
    config, categories = [], {}
    for name, value in settings.items():
        category, _, setting = name.partition('.')
        if setting:
            categories.setdefault(category, {})[setting] = value
        else:
            config.append(f'{name}={value}')
    config += [f'{category}=({settings_config(inside)})' for category, inside in categories.items()]
    return ','.join(config)

# metadata:create returns the configuration to recreate a table with. A layered table reports the
# settings it was created with, the same as a table that isn't layered, on the node that created it
# and on a node that got it from a checkpoint, before and after the node changes role. Creating the
# table again from what it reports gives the same table.
#
# Every WT_SESSION.create setting is listed in one of the dictionaries below, by itself or by its
# category, and the test fails for a setting that is in none of them. Put a new setting in settings,
# unless a layered table has its own rule for it.
@disagg_test_class
class test_layered_config17(DisaggSchemaEpochMixin, wttest.WiredTigerTestCase):
    conn_config = 'disaggregated=(role="leader",lose_all_my_data=true)'
    conn_config_follower = 'disaggregated=(role="follower")'
    formats = 'key_format=S,value_format=S'

    # A layered table reports these as a plain table does. Each has a value that isn't its default.
    settings = {
        'access_pattern_hint': 'random',
        'allocation_size': '1KB',
        'app_metadata': '(formatVersion=1)',
        'assert.commit_timestamp': 'always',
        'assert.durable_timestamp': 'always',
        'assert.read_timestamp': 'always',
        'assert.write_timestamp': 'on',
        'block_allocation': 'first',
        'block_compressor': 'nop',
        'cache_resident': 'true',
        'checksum': 'off',
        'columns': '(k,v)',
        'dictionary': '100',
        'disaggregated.storage_tier': 'cold',
        'internal_item_max': '1KB',
        'internal_key_max': '1KB',
        'internal_key_truncate': 'false',
        'internal_page_max': '8KB',
        'key_format': 'i',
        'key_gap': '5',
        'leaf_item_max': '1KB',
        'leaf_key_max': '1KB',
        'leaf_page_max': '8KB',
        'leaf_value_max': '1KB',
        'memory_page_image_max': '1MB',
        'memory_page_max': '1MB',
        'os_cache_dirty_max': '1MB',
        'os_cache_max': '1MB',
        'prefix_compression': 'true',
        'prefix_compression_min': '2',
        'split_deepen_min_child': '100',
        'split_deepen_per_child': '50',
        'split_pct': '88',
        'value_format': 'i',
        'verbose': '[write_timestamp]',
        'write_timestamp_usage': 'ordered',
    }

    # A layered table has its own rule for these. test_layered_rules checks what it reports.
    layered_rules = {
        'block_manager': 'decided by the layered table, so every value creates the same table',
        'disaggregated.page_log': 'the page log of the connection',
        'in_memory': 'decided by the layered table, and rejected when enabled',
        'ingest': 'names the ingest table',
        'log': 'always disabled',
        'source': 'names the layered table',
        'stable': 'names the stable table',
        'type': 'layered',
    }

    # These have no other value to create a table with here.
    fixed = {
        'colgroups': 'a layered table has no named column groups',
        'collator': 'a layered table has no custom collator',
        'encryption.keyid': 'needs an encrypted database',
        'encryption.name': 'needs an encrypted database',
        'exclusive': 'applies to the create call',
        'extractor': 'removed',
        'format': 'has a single value',
        'huffman_key': 'no longer supported',
        'huffman_value': 'no longer supported',
        'ignore_in_memory_cache_size': 'needs an in-memory database',
        'immutable': 'applies to an index',
        'import': 'applies to the create call',
        'lsm': 'removed',
        'tiered_storage': 'needs tiered storage',
    }

    # What a file records about its own state, not about how it was created.
    file_state = ('checkpoint', 'checkpoint_backup_info', 'checkpoint_lsn', 'id', 'version')

    uris = [
        ('table', dict(uri='table:{}', layered=',type=layered',
            reported_type='layered', reported_source='"layered:{}"')),
        ('layered', dict(uri='layered:{}', layered='', reported_type='file', reported_source='')),
    ]
    scenarios = make_scenarios(gen_disagg_storages(disagg_only=True), uris)

    def conn_extensions(self, extlist):
        self.add_scenario_config()
        extlist.extension('compressors', 'nop')
        return self.disagg_conn_extensions(extlist)

    def setUp(self):
        super().setUp()
        self.listed = set(self.settings) | set(self.layered_rules) | set(self.fixed)
        self.session.create('table:plain', self.formats)
        self.defaults = config_settings(self.created_config(self.session, 'table:plain'))

    def created_config(self, session, uri):
        with WiredTigerCursor(session, 'metadata:create') as cursor:
            return cursor[uri]

    # Return what a table reports. A setting its category leaves out has its default.
    def created_settings(self, session, uri):
        return {**self.defaults, **config_settings(self.created_config(session, uri))}

    # Return the dictionary entry a setting is listed under: its own, or the nearest category's.
    def listed_as(self, name):
        entry = name
        while '.' in entry and entry not in self.listed:
            entry = entry.rpartition('.')[0]
        return entry if entry in self.listed else name

    # Return the settings a layered table reports as a plain table does.
    def common_settings(self, settings):
        return {name: value for name, value in settings.items()
            if self.listed_as(name) not in self.layered_rules}

    # Return how the ingest and stable tables of a layered table were created, for those it has.
    def constituent_settings(self, conn, uri):
        session = conn.open_session('debug=(allow_internal_access=true)')
        constituents = {}
        with WiredTigerCursor(session, 'metadata:') as cursor:
            for constituent in ('ingest', 'stable'):
                cursor.set_key(f'file:{uri.partition(":")[2]}.wt_{constituent}')
                if cursor.search() == 0:
                    constituents[constituent] = {
                        name: value for name, value in config_settings(cursor.get_value()).items()
                        if name.partition('.')[0] not in self.file_state}
        session.close()
        return constituents

    # Create a plain and a layered table with a configuration. Return the layered table's URI and
    # what the plain table reports, which is what the layered table should.
    def create_tables(self, session, name, config):
        session.create(f'table:plain_{name}', f'{self.formats},{config}')
        uri = self.uri.format(f'layered_{name}')
        session.create(uri, f'{self.formats},{config}{self.layered}')
        return uri, self.common_settings(self.created_settings(session, f'table:plain_{name}'))

    # Create a plain and a layered table with each setting.
    def create_table_per_setting(self, session):
        tables = []
        for name, value in self.settings.items():
            tables.append(self.create_tables(session, name, settings_config({name: value})))
            self.assertNotEqual(tables[-1][1][name], self.defaults[name],
                f'{name} is created with its default')
        return tables

    # Check that layered tables report what the plain tables created like them do, to a search and
    # to a scan.
    def check_reports(self, session, tables):
        with WiredTigerCursor(session, 'metadata:create') as cursor:
            scanned = dict(cursor)
        for uri, expected in tables:
            reported = self.created_settings(session, uri)
            self.assertEqual(self.common_settings(reported), expected, uri)
            self.assertEqual(scanned[uri], self.created_config(session, uri), uri)

    # Check that creating a layered table again from what it reports gives the same table.
    def check_recreated(self, conn, session, tables):
        for uri, _ in tables:
            constituents = self.constituent_settings(conn, uri)
            created = self.created_config(session, uri)
            session.drop(uri)
            session.create(uri, created)
            self.assertEqual(self.constituent_settings(conn, uri), constituents, uri)
            self.assertEqual(self.created_config(session, uri), created, uri)

    # Use each table, as an application getting a cursor on it does.
    def use_tables(self, session, tables):
        for uri, _ in tables:
            with WiredTigerCursor(session, uri) as cursor:
                self.assertEqual(cursor.next(), wiredtiger.WT_NOTFOUND)

    def test_settings_are_listed(self):
        self.assertEqual({self.listed_as(name) for name in self.defaults}, self.listed)

    def test_layered_rules(self):
        for block_manager in ('default', 'disagg'):
            uri = self.uri.format(f'rules_{block_manager}')
            table = uri.partition(':')[2]
            self.session.create(uri,
                f'{self.formats},block_manager={block_manager},in_memory=false{self.layered}')
            expected = {
                'block_manager': 'default',
                'disaggregated.page_log': self.page_log(),
                'in_memory': 'false',
                'ingest': f'"file:{table}.wt_ingest"',
                'log.enabled': 'false',
                'source': self.reported_source.format(table),
                'stable': f'"file:{table}.wt_stable"',
                'type': self.reported_type,
            }
            self.assertEqual({self.listed_as(name) for name in expected}, set(self.layered_rules))
            reported = self.created_settings(self.session, uri)
            self.assertEqual({name: reported[name] for name in expected}, expected)

        self.assertRaisesWithMessage(wiredtiger.WiredTigerError,
            lambda: self.session.create(
                self.uri.format('rejected'), f'{self.formats},in_memory=true{self.layered}'),
            '/In-memory is not supported for layered/')

    def test_created_on_leader(self):
        tables = self.create_table_per_setting(self.session)
        self.check_reports(self.session, tables)
        self.check_recreated(self.conn, self.session, tables)

    def test_created_on_follower(self):
        self.leader_checkpoint(1)
        conn_follow, session_follow = self.open_follower()
        tables = self.create_table_per_setting(session_follow)
        self.check_reports(session_follow, tables)
        self.check_recreated(conn_follow, session_follow, tables)
        self.close_follower(conn_follow, session_follow)

    def test_all_settings_together(self):
        tables = [self.create_tables(self.session, 'all', settings_config(self.settings))]
        self.check_reports(self.session, tables)
        self.check_recreated(self.conn, self.session, tables)

    # A follower gets tables from a checkpoint of the leader.
    def test_picked_up_by_follower(self):
        tables = self.create_table_per_setting(self.session)
        self.leader_checkpoint(1)
        conn_follow, session_follow = self.open_follower()
        self.check_reports(session_follow, tables)
        self.use_tables(session_follow, tables)
        self.check_reports(session_follow, tables)
        self.close_follower(conn_follow, session_follow)

    # A node that restarts gets its tables back from a checkpoint.
    def test_restarted(self):
        tables = self.create_table_per_setting(self.session)
        self.leader_checkpoint(1)
        self.restart_without_local_files(step_up=True)
        self.check_reports(self.session, tables)
        self.use_tables(self.session, tables)
        self.check_reports(self.session, tables)

    # Tables created on a follower, with and without their creation published, report the same once
    # the follower becomes the leader.
    def check_stepped_up(self, published):
        self.step_down()
        if published:
            self.set_stable_epoch(1)
        tables = self.create_table_per_setting(self.session)
        if published:
            for uri, _ in tables:
                self.publish(uri, epoch=5)
        self.check_reports(self.session, tables)
        self.step_up()
        self.check_reports(self.session, tables)

    def test_stepped_up_published(self):
        self.check_stepped_up(True)

    def test_stepped_up_unpublished(self):
        self.check_stepped_up(False)

    # Tables created while the leader is stepping down.
    def test_created_while_stepping_down(self):
        self.conn.set_timestamp('step_down_timestamp=' + self.timestamp_str(10))
        tables = self.create_table_per_setting(self.session)
        self.check_reports(self.session, tables)
