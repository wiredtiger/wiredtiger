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
import os, re, shutil, sys
import wttest
from helper import copy_wiredtiger_home

# test_txn35.py
#   Opening a database that holds a file with a large ID must not take memory in proportion to
#   that ID, and recovery must still apply logged operations to the right files.
class test_txn35(wttest.WiredTigerTestCase):
    conn_config = 'log=(enabled)'

    # Created in this order, so the file IDs are not in the order of the names.
    names = ['txn35_c', 'txn35_a', 'txn35_b']

    # Far more IDs than files: at a few tens of bytes per ID this is over a gigabyte.
    large_file_id = 48000000
    max_growth_mb = 256

    def open_and_check_memory(self, home):
        # Resetting peak memory needs /proc, elsewhere only open the database.
        if not sys.platform.startswith('linux'):
            return self.wiredtiger_open(home, self.conn_config)
        import resource
        with open('/proc/self/clear_refs', 'w') as f:
            f.write('5')    # Reset this process's peak memory.
        before = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        conn = self.wiredtiger_open(home, self.conn_config)
        growth_mb = (resource.getrusage(resource.RUSAGE_SELF).ru_maxrss - before) / 1024
        self.assertLess(growth_mb, self.max_growth_mb)
        return conn

    def test_recovery_large_file_id(self):
        for name in self.names:
            self.session.create('table:' + name, 'key_format=S,value_format=S')
            cursor = self.session.open_cursor('table:' + name)
            cursor['before_backup'] = name
            cursor.close()
        self.session.checkpoint()

        # Take a backup, then give one file a large ID in the backup's metadata. The metadata is
        # text: a line with the URI, then a line with its configuration.
        os.mkdir('backup')
        cursor = self.session.open_cursor('backup:')
        while cursor.next() == 0:
            shutil.copy(cursor.get_key(), 'backup')
        cursor.close()
        path = os.path.join('backup', 'WiredTiger.backup')
        with open(path, newline='') as f:
            metadata = f.read()
        metadata, changed = re.subn(r'(\nfile:%s\.wt\n[^\n]*?,id=)\d+' % self.names[1],
            r'\g<1>%d' % self.large_file_id, metadata)
        self.assertEqual(changed, 1)
        with open(path, 'w', newline='') as f:
            f.write(metadata)

        # Open the backup, write to every table and empty one, then copy the directory without
        # closing so those operations exist only in the log of the copy.
        conn = self.open_and_check_memory('backup')
        session = conn.open_session()
        for name in self.names:
            cursor = session.open_cursor('table:' + name)
            cursor['only_in_log'] = name
            cursor.close()
        self.assertEqual(session.truncate('table:' + self.names[0], None, None, None), 0)
        session.log_flush('sync=on')
        copy_wiredtiger_home(self, 'backup', 'crash')
        conn.close()

        # Recovery replays each operation into the right file.
        conn = self.open_and_check_memory('crash')
        session = conn.open_session()
        for name in self.names:
            cursor = session.open_cursor('table:' + name)
            found = {key: value for key, value in cursor}
            cursor.close()
            if name == self.names[0]:
                self.assertEqual(found, {})
            else:
                self.assertEqual(found, {'before_backup': name, 'only_in_log': name})
        conn.close()
