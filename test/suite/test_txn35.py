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
try:
    # Not available on Windows.
    import resource
except ImportError:
    resource = None

# test_txn35.py
#   Opening a database that holds a file with a large ID must not take memory in proportion to
#   that ID, and recovery must still apply logged operations to each file.
class test_txn35(wttest.WiredTigerTestCase):
    conn_config = 'log=(enabled)'
    backup_dir = 'backup'
    crash_dir = 'crash'

    # Created in this order, so the files' IDs are not in the order of their names.
    names = ['txn35_c', 'txn35_a', 'txn35_d', 'txn35_b']
    large_id_name = 'txn35_a'
    truncated_name = 'txn35_d'

    # Far more IDs than files: at a few tens of bytes per ID this is over a gigabyte.
    large_file_id = 48000000
    max_growth_mb = 256

    def reset_peak_memory(self):
        # Where the platform cannot reset the peak, an earlier peak in this process can hide growth.
        try:
            with open('/proc/self/clear_refs', 'w') as f:
                f.write('5')
        except OSError:
            pass

    def peak_memory_mb(self):
        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        return peak / (1024 * 1024) if sys.platform == 'darwin' else peak / 1024

    def open_and_measure(self, home):
        if resource is None:
            return self.wiredtiger_open(home, self.conn_config), 0
        self.reset_peak_memory()
        before = self.peak_memory_mb()
        conn = self.wiredtiger_open(home, self.conn_config)
        return conn, self.peak_memory_mb() - before

    def check_growth(self, home, growth):
        self.assertLess(growth, self.max_growth_mb,
            'opening %s grew peak memory by %d MB with a file ID of %d' %
            (home, growth, self.large_file_id))

    def set_backup_file_id(self):
        # A backup lists its metadata as text, one line for a URI and the next for its
        # configuration. Change the ID one table's file will have when the backup is opened.
        path = os.path.join(self.backup_dir, 'WiredTiger.backup')
        with open(path) as f:
            lines = f.read().split('\n')
        changed = 0
        for i in range(len(lines) - 1):
            if lines[i] == 'file:%s.wt' % self.large_id_name:
                lines[i + 1], n = re.subn(
                    r'(^|,)id=\d+', r'\g<1>id=%d' % self.large_file_id, lines[i + 1], count=1)
                changed += n
        self.assertEqual(changed, 1)
        with open(path, 'w') as f:
            f.write('\n'.join(lines))

    def test_recovery_large_file_id(self):
        for name in self.names:
            self.session.create('table:' + name, 'key_format=S,value_format=S')
            cursor = self.session.open_cursor('table:' + name)
            cursor['before_backup'] = name
            cursor.close()
        self.session.checkpoint()

        os.mkdir(self.backup_dir)
        backup_cursor = self.session.open_cursor('backup:')
        while backup_cursor.next() == 0:
            shutil.copy(backup_cursor.get_key(), self.backup_dir)
        backup_cursor.close()
        self.set_backup_file_id()

        # Open the backup, then write to every table, empty one, and copy the directory without
        # closing, so those operations exist only in the log of the copy.
        conn, growth = self.open_and_measure(self.backup_dir)
        session = conn.open_session()
        for name in self.names:
            cursor = session.open_cursor('table:' + name)
            self.assertEqual(cursor['before_backup'], name)
            cursor['only_in_log'] = name
            cursor.close()
        self.assertEqual(session.truncate('table:' + self.truncated_name, None, None, None), 0)
        session.log_flush('sync=on')
        copy_wiredtiger_home(self, self.backup_dir, self.crash_dir)
        conn.close()
        self.check_growth(self.backup_dir, growth)

        # Recovery replays the logged operations into the right files.
        conn, growth = self.open_and_measure(self.crash_dir)
        session = conn.open_session()
        for name in self.names:
            cursor = session.open_cursor('table:' + name)
            found = {key: value for key, value in cursor}
            cursor.close()
            if name == self.truncated_name:
                self.assertEqual(found, {})
            else:
                self.assertEqual(found, {'before_backup': name, 'only_in_log': name})
        conn.close()
        self.check_growth(self.crash_dir, growth)
