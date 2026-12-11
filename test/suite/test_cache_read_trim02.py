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

import ctypes
import wiredtiger, wttest

# [TEST_TAGS]
# eviction
# [END_TAGS]

# Memory held by a scan of sparse index-like pages must stay near the cache size. Each leaf page
# holds about one entry, so it is far smaller than the file block it was read from.
class test_cache_read_trim02(wttest.WiredTigerTestCase):
    uri = 'table:test_cache_read_trim02'
    keep_every = 13

    class MallInfo(ctypes.Structure):
        _fields_ = [(n, ctypes.c_int) for n in ('arena', 'ordblks', 'smblks', 'hblks', 'hblkhd',
            'usmblks', 'fsmblks', 'uordblks', 'fordblks', 'keepcost')]

    class MallInfo2(ctypes.Structure):
        _fields_ = [(n, ctypes.c_size_t) for n in ('arena', 'ordblks', 'smblks', 'hblks',
            'hblkhd', 'usmblks', 'fsmblks', 'uordblks', 'fordblks', 'keepcost')]

    def scan_config(self, cache_size):
        return 'statistics=(all),mmap=false,cache_size=%d' % cache_size

    def conn_config(self):
        return self.scan_config(64 * 1024 * 1024)

    def key(self, i):
        return ('k%012d' % i).ljust(300, 'x')

    # Bytes currently allocated through malloc, which excludes freed memory held by the allocator.
    def allocated_bytes(self):
        info = self.mallinfo()
        return info.uordblks + info.hblkhd

    def setUp(self):
        super().setUp()
        # Older C libraries only have the variant with int fields, which is enough for the sizes
        # used here.
        try:
            self.libc = ctypes.CDLL(None)
            try:
                self.libc.mallinfo2.restype = self.MallInfo2
                self.mallinfo = self.libc.mallinfo2
            except AttributeError:
                self.libc.mallinfo.restype = self.MallInfo
                self.mallinfo = self.libc.mallinfo
        except (OSError, AttributeError):
            self.skipTest('requires mallinfo')

        # Skip where the allocator does not account allocations, such as under a sanitizer.
        before = self.allocated_bytes()
        block = ctypes.create_string_buffer(32 * 1024 * 1024)
        grown = self.allocated_bytes() - before
        del block
        if grown < 16 * 1024 * 1024:
            self.skipTest('allocator does not report allocated bytes')

    def scan_memory_bounded(self, nrows, cache_size):
        self.session.create(self.uri, 'key_format=S,value_format=S,allocation_size=4KB,'
            'leaf_page_max=4KB,internal_page_max=4KB')

        c = self.session.open_cursor(self.uri, None, 'bulk')
        for i in range(nrows):
            c[self.key(i)] = ''
        c.close()
        self.session.checkpoint()

        # Leave about one entry in every leaf page.
        c = self.session.open_cursor(self.uri)
        for i in range(nrows):
            if i % self.keep_every != 0:
                c.set_key(self.key(i))
                self.assertEqual(c.remove(), 0)
        c.close()
        self.session.checkpoint()
        self.session.checkpoint()

        # Reopen so that every page is read from disk into a small cache.
        self.reopen_conn(config=self.scan_config(cache_size))
        before = self.allocated_bytes()
        peak = 0
        count = 0
        c = self.session.open_cursor(self.uri)
        for _ in c:
            count += 1
            if count % 1000 == 0:
                peak = max(peak, self.allocated_bytes() - before)
        c.close()
        peak = max(peak, self.allocated_bytes() - before)
        self.assertEqual(count, len(range(0, nrows, self.keep_every)))

        stats = self.session.open_cursor('statistics:', None, None)
        evicted = stats[wiredtiger.stat.conn.cache_eviction_pages_seen][2]
        trimmed = stats[wiredtiger.stat.conn.cache_read_trimmed][2]
        inuse = stats[wiredtiger.stat.conn.cache_bytes_inuse][2]
        image = stats[wiredtiger.stat.conn.cache_bytes_image][2]
        stats.close()
        self.pr('peak=%d cache_size=%d inuse=%d image=%d evicted=%d trimmed=%d' %
                (peak, cache_size, inuse, image, evicted, trimmed))

        # Read buffers left at the block size would hold several times what the cache accounts for.
        self.assertLess(peak, 3 * cache_size // 2,
            'peak memory growth %d, cache in use %d, page images %d' % (peak, inuse, image))

        # The pages must have been read and evicted, or the bound proves nothing.
        self.assertGreater(trimmed, 0)
        self.assertGreater(evicted, 0)

    def test_scan_memory_bounded(self):
        self.scan_memory_bounded(1000000, 16 * 1024 * 1024)

    @wttest.largeworkloadtest('large workload, several minutes')
    def test_scan_memory_bounded_large(self):
        self.scan_memory_bounded(6000000, 96 * 1024 * 1024)
