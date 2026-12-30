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

# metadata:create returns the configuration that can be used to create a table with exactly the
# same settings. Test this for layered tables, with every setting that can be given to them.

import os, sys
import wiredtiger, wttest
from helper import WiredTigerCursor
from helper_disagg import disagg_test_class, DisaggSchemaEpochMixin, gen_disagg_storages
from wtscenario import make_scenarios

# The definitions of the settings, to check their defaults and that the test covers all of them.
sys.path.append(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', 'dist'))
import api_data

# A helper to split a configuration string into a dictionary of its top-level settings.
# The value of a category, such as (a=1,b=2), is kept as one string.
def config_to_dict(config):
    result, depth, quoted, start = {}, 0, False, 0
    for pos, char in enumerate(config + ','):
        if char == '"':
            quoted = not quoted
        elif not quoted and char in '([':
            depth += 1
        elif not quoted and char in ')]':
            depth -= 1
        elif not quoted and depth == 0 and char == ',':
            name, _, value = config[start:pos].partition('=')
            start = pos + 1
            if name:
                result[name] = value
    return result

# Return the default of a setting as a configuration reports it.
def default_of(setting):
    if setting.subconfig:
        defaults = [f'{sub.name}={default_of(sub)}' for sub in sorted(setting.subconfig)]
        return f'({",".join(defaults)})'
    # A setting that takes any name is reported empty when it is none.
    if setting.default == 'none' and not setting.flags.get('choices'):
        return ''
    return str(setting.default)

@disagg_test_class
class test_layered_config17(DisaggSchemaEpochMixin, wttest.WiredTigerTestCase):
    conn_config = 'disaggregated=(role="leader",lose_all_my_data=true)'
    conn_config_follower = 'disaggregated=(role="follower")'
    maxDiff = None

    # Every WT_SESSION.create setting, as it is defined.
    api_data_settings = api_data.methods['WT_SESSION.create'].config

    # The settings the tables are created with, each with a value that isn't its default. A new
    # WT_SESSION.create setting goes here or into left_at_default.
    settings = [
        'access_pattern_hint=random',
        'allocation_size=1KB',
        'app_metadata=(formatVersion=1)',
        'assert=(commit_timestamp=always,durable_timestamp=always,read_timestamp=always,'
            'write_timestamp=on)',
        'block_allocation=first',
        'block_compressor=nop',
        'cache_resident=true',
        'checksum=off',
        'columns=(k,v)',
        'dictionary=100',
        'disaggregated=(storage_tier=cold)',
        'internal_item_max=1KB',
        'internal_key_max=1KB',
        'internal_key_truncate=false',
        'internal_page_max=8KB',
        'key_format=i',
        'key_gap=5',
        'leaf_item_max=1KB',
        'leaf_key_max=1KB',
        'leaf_page_max=8KB',
        'leaf_value_max=1KB',
        'memory_page_image_max=1MB',
        'memory_page_max=1MB',
        'os_cache_dirty_max=1MB',
        'os_cache_max=1MB',
        'prefix_compression=true',
        'prefix_compression_min=2',
        'split_deepen_min_child=100',
        'split_deepen_per_child=50',
        'split_pct=88',
        'value_format=i',
        'verbose=[write_timestamp]',
        'write_timestamp_usage=ordered',
    ]

    # All the settings together, for the tests that create one table.
    all_settings = ','.join(settings)

    # The settings the tables aren't created with, and why.
    left_at_default = {
        'block_manager',                # A layered table decides it for its two tables.
        'colgroups',                    # A layered table cannot have named column groups.
        'collator',                     # A layered table cannot have a custom collator.
        'encryption',                   # Needs a database opened with encryption.
        'exclusive',                    # Applies to the create call, it isn't kept.
        'extractor',                    # Removed.
        'format',                       # Has a single value.
        'huffman_key',                  # No longer supported.
        'huffman_value',                # No longer supported.
        'ignore_in_memory_cache_size',  # Needs an in-memory database.
        'immutable',                    # Applies to an index.
        'import',                       # Applies to the create call, it isn't kept.
        'in_memory',                    # A layered table decides it for its two tables.
        'ingest',                       # A layered table names its own ingest table.
        'log',                          # A layered table is never logged.
        'lsm',                          # Removed.
        'source',                       # Follows from the way the table is created.
        'stable',                       # A layered table names its own stable table.
        'tiered_storage',               # Removed.
        'type',                         # Follows from the way the table is created.
    }

    # The two ways to create a layered table, and the source and type each of them reports.
    uris = [
        ('table', dict(uri='table:t', layered_config='block_manager=disagg,type=layered',
            reported_source='"layered:t"', reported_type='layered')),
        ('layered', dict(uri='layered:t', layered_config='',
            reported_source='', reported_type='file')),
    ]
    scenarios = make_scenarios(gen_disagg_storages(disagg_only=True), uris)

    def conn_extensions(self, extlist):
        self.add_scenario_config()
        extlist.extension('compressors', 'nop')
        return self.disagg_conn_extensions(extlist)

    def created_config(self, session, uri):
        with WiredTigerCursor(session, 'metadata:create') as cursor:
            return cursor[uri]

    # Return what a table created with a configuration should report: its settings as they were
    # given, the others as a table created with no settings reports them.
    def expected(self, config):
        return {**self.defaults, **config_to_dict(config)}

    def setUp(self):
        super().setUp()
        # What a layered table created with no settings reports.
        self.session.create(self.uri, self.layered_config)
        self.defaults = config_to_dict(self.created_config(self.session, self.uri))
        self.session.drop(self.uri)

    # Create a table with a configuration and check what it reports. Then check that creating it
    # again from what it reports gives a table that reports the same.
    def check_created(self, session, config):
        session.create(self.uri, f'{config},{self.layered_config}')
        reported = self.created_config(session, self.uri)
        self.assertEqual(config_to_dict(reported), self.expected(config), config)
        session.drop(self.uri)

        # Create it again from what it reported.
        session.create(self.uri, reported)
        reported = self.created_config(session, self.uri)
        self.assertEqual(config_to_dict(reported), self.expected(config), config)
        session.drop(self.uri)

    # A layered table created with no settings reports the defaults from api_data.py. Every setting
    # is either tested here or listed in left_at_default.
    def test_defaults(self):
        defaults = {setting.name: default_of(setting) for setting in self.api_data_settings}
        self.assertEqual(config_to_dict(self.all_settings).keys() | self.left_at_default, defaults.keys())

        # A layered table decides these settings itself, so they are not the defaults.
        self.assertEqual(self.defaults, {**defaults,
            'disaggregated': f'(page_log={self.ds_name})',
            'ingest': '"file:t.wt_ingest"',
            'log': '(enabled=false)',
            'source': self.reported_source,
            'stable': '"file:t.wt_stable"',
            'type': self.reported_type,
        })

    # Test setting every setting in isolation on a leader
    def test_created_on_leader(self):
        for setting in self.settings:
            self.check_created(self.session, setting)

    # Test setting every setting in isolation on a follower
    def test_created_on_follower(self):
        self.leader_checkpoint(1)
        conn_follow, session_follow = self.open_follower()

        for setting in self.settings:
            self.check_created(session_follow, setting)
        self.close_follower(conn_follow, session_follow)

    # Test the settings after a follower picks up a checkpoint, with all the settings together for
    # simplicity. The follower gets the stable table from the checkpoint and creates its ingest
    # table on first use.
    def test_picked_up_by_follower(self):
        self.session.create(self.uri, f'{self.all_settings},{self.layered_config}')
        self.leader_checkpoint(1)
        conn_follow, session_follow = self.open_follower()

        # The follower has the table from the checkpoint and hasn't used it yet.
        reported = self.created_config(session_follow, self.uri)
        self.assertEqual(config_to_dict(reported), self.expected(self.all_settings))

        # The first use creates the ingest table.
        session_follow.begin_transaction()
        cursor = session_follow.open_cursor(self.uri)
        cursor[1] = 1
        cursor.close()

        session_follow.commit_transaction(f'commit_timestamp={self.timestamp_str(2)}')
        reported = self.created_config(session_follow, self.uri)
        self.assertEqual(config_to_dict(reported), self.expected(self.all_settings))
        self.close_follower(conn_follow, session_follow)

    # Test the settings surviving a step-up, with all the settings together for simplicity. A
    # step-up creates the stable tables that are missing.
    def test_stepped_up(self):
        self.step_down()
        self.session.create(self.uri, f'{self.all_settings},{self.layered_config}')
        self.step_up()

        reported = self.created_config(self.session, self.uri)
        self.assertEqual(config_to_dict(reported), self.expected(self.all_settings))

    # A layered table cannot be in-memory: its stable table never is.
    def test_in_memory_rejected(self):
        self.assertRaisesWithMessage(wiredtiger.WiredTigerError,
            lambda: self.session.create(self.uri, f'in_memory=true,{self.layered_config}'),
            '/In-memory is not supported for layered/')
