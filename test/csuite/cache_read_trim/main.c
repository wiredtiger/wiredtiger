/*-
 * Public Domain 2014-present MongoDB, Inc.
 * Public Domain 2008-2014 WiredTiger, Inc.
 *
 * This is free and unencumbered software released into the public domain.
 *
 * Anyone is free to copy, modify, publish, use, compile, sell, or
 * distribute this software, either in source code form or as a compiled
 * binary, for any purpose, commercial or non-commercial, and by any
 * means.
 *
 * In jurisdictions that recognize copyright laws, the author or authors
 * of this software dedicate any and all copyright interest in the
 * software to the public domain. We make this dedication for the benefit
 * of the public at large and to the detriment of our heirs and
 * successors. We intend this dedication to be an overt act of
 * relinquishment in perpetuity of all present and future rights to this
 * software under copyright law.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND,
 * EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF
 * MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT.
 * IN NO EVENT SHALL THE AUTHORS BE LIABLE FOR ANY CLAIM, DAMAGES OR
 * OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE,
 * ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR
 * OTHER DEALINGS IN THE SOFTWARE.
 */
#include "test_util.h"

#if defined(__GLIBC__) && defined(__GLIBC_PREREQ)
#include <malloc.h>
#define HAVE_ALLOCATED_BYTES 1
#endif

/*
 * Memory held by a scan of sparse index-like pages must stay near the cache size. Each leaf page
 * holds about one entry, so it is far smaller than the file block it was read from. If the read
 * buffers stay at the block size, the memory held is several times what the cache accounts for.
 *
 * The record count sets the size of the workload, and the cache size scales with it.
 */
#define KEEP_EVERY 13
#define KEY_SIZE 300
#define RECORDS_PER_CACHE_MB 62500
#define SAMPLE_INTERVAL 1000
#define TABLE_URI "table:cache_read_trim"

#ifdef HAVE_ALLOCATED_BYTES
/*
 * allocated_bytes --
 *     Bytes currently allocated through malloc. Memory freed but held by the allocator does not
 *     count.
 */
static size_t
allocated_bytes(void)
{
/* The malloc information is returned as a structure. */
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Waggregate-return"
#if __GLIBC_PREREQ(2, 33)
    struct mallinfo2 info;

    info = mallinfo2();
    return ((size_t)info.uordblks + (size_t)info.hblkhd);
#else
    struct mallinfo info;

    /* The fields are ints, which is enough for the sizes used here. */
    info = mallinfo();
    return ((size_t)(unsigned int)info.uordblks + (size_t)(unsigned int)info.hblkhd);
#endif
#pragma GCC diagnostic pop
}

/*
 * allocator_reports_usage --
 *     Whether the allocator accounts for allocations, which it does not under a sanitizer.
 */
static bool
allocator_reports_usage(void)
{
    void *volatile block;
    size_t before, grown;

    before = allocated_bytes();
    block = malloc(32 * WT_MEGABYTE);
    testutil_assert(block != NULL);
    grown = allocated_bytes() - before;
    free(block);
    return (grown >= 16 * WT_MEGABYTE);
}

/*
 * make_key --
 *     Build a fixed size key.
 */
static void
make_key(char *key, uint64_t i)
{
    memset(key, 'x', KEY_SIZE);
    key[KEY_SIZE] = '\0';
    testutil_snprintf(key, KEY_SIZE + 1, "k%012" PRIu64, i);
    key[strlen(key)] = 'x';
}

/*
 * populate --
 *     Load the table, then leave about one entry in every leaf page.
 */
static void
populate(TEST_OPTS *opts, WT_SESSION *session)
{
    WT_CURSOR *cursor;
    uint64_t i;
    char key[KEY_SIZE + 1];

    testutil_check(session->create(session, TABLE_URI,
      "key_format=S,value_format=S,allocation_size=4KB,leaf_page_max=4KB,internal_page_max=4KB"));

    testutil_check(session->open_cursor(session, TABLE_URI, NULL, "bulk", &cursor));
    for (i = 0; i < opts->nrecords; ++i) {
        make_key(key, i);
        cursor->set_key(cursor, key);
        cursor->set_value(cursor, "");
        testutil_check(cursor->insert(cursor));
    }
    testutil_check(cursor->close(cursor));
    testutil_check(session->checkpoint(session, NULL));

    testutil_check(session->open_cursor(session, TABLE_URI, NULL, NULL, &cursor));
    for (i = 0; i < opts->nrecords; ++i) {
        if (i % KEEP_EVERY == 0)
            continue;
        make_key(key, i);
        cursor->set_key(cursor, key);
        testutil_check(cursor->remove(cursor));
    }
    testutil_check(cursor->close(cursor));
    testutil_check(session->checkpoint(session, NULL));
    testutil_check(session->checkpoint(session, NULL));
}

/*
 * get_stat --
 *     Read a connection statistic.
 */
static int64_t
get_stat(WT_SESSION *session, int stat)
{
    WT_CURSOR *cursor;
    int64_t value;

    testutil_check(session->open_cursor(session, "statistics:", NULL, NULL, &cursor));
    cursor->set_key(cursor, stat);
    testutil_check(cursor->search(cursor));
    testutil_check(cursor->get_value(cursor, NULL, NULL, &value));
    testutil_check(cursor->close(cursor));
    return (value);
}
#endif

/*
 * main --
 *     Scan a table of sparse pages with a cache much smaller than the data, and check that the
 *     memory the scan holds stays near the cache size.
 */
int
main(int argc, char *argv[])
{
    TEST_OPTS *opts, _opts;

    opts = &_opts;
    memset(opts, 0, sizeof(*opts));
    opts->nrecords = RECORDS_PER_CACHE_MB * 96;
    testutil_check(testutil_parse_opts(argc, argv, opts));
    testutil_recreate_dir(opts->home);

#ifndef HAVE_ALLOCATED_BYTES
    (void)printf("skipping: the allocator does not report allocated bytes\n");
    testutil_cleanup(opts);
    return (EXIT_SUCCESS);
#else
    WT_CURSOR *cursor;
    WT_SESSION *session;
    size_t baseline, cache_size, peak;
    uint64_t count;
    int64_t evicted, trimmed;
    char config[128];

    if (!allocator_reports_usage()) {
        (void)printf("skipping: the allocator does not report allocated bytes\n");
        testutil_cleanup(opts);
        return (EXIT_SUCCESS);
    }

    cache_size = (opts->nrecords / RECORDS_PER_CACHE_MB) * WT_MEGABYTE;
    testutil_assert(cache_size > 0);

    testutil_check(wiredtiger_open(
      opts->home, NULL, "create,cache_size=64MB,mmap=false,statistics=(all)", &opts->conn));
    testutil_check(opts->conn->open_session(opts->conn, NULL, NULL, &session));
    populate(opts, session);
    testutil_check(opts->conn->close(opts->conn, NULL));

    /* Reopen so that every page is read from disk into a small cache. */
    testutil_snprintf(
      config, sizeof(config), "cache_size=%" WT_SIZET_FMT ",mmap=false,statistics=(all)", cache_size);
    testutil_check(wiredtiger_open(opts->home, NULL, config, &opts->conn));
    testutil_check(opts->conn->open_session(opts->conn, NULL, NULL, &session));

    baseline = allocated_bytes();
    peak = 0;
    count = 0;
    testutil_check(session->open_cursor(session, TABLE_URI, NULL, NULL, &cursor));
    while (cursor->next(cursor) == 0) {
        if (++count % SAMPLE_INTERVAL == 0)
            peak = WT_MAX(peak, allocated_bytes() - baseline);
    }
    testutil_check(cursor->close(cursor));
    peak = WT_MAX(peak, allocated_bytes() - baseline);
    testutil_assert(count == (opts->nrecords + KEEP_EVERY - 1) / KEEP_EVERY);

    trimmed = get_stat(session, WT_STAT_CONN_CACHE_READ_TRIMMED);
    evicted = get_stat(session, WT_STAT_CONN_CACHE_EVICTION_PAGES_SEEN);
    (void)printf("peak=%" WT_SIZET_FMT " cache_size=%" WT_SIZET_FMT " evicted=%" PRId64
                 " trimmed=%" PRId64 "\n",
      peak, cache_size, evicted, trimmed);

    /* Read buffers left at the block size would hold several times what the cache accounts for. */
    testutil_assertfmt(peak < cache_size + cache_size / 2,
      "peak memory growth %" WT_SIZET_FMT " is not within 1.5x the cache size %" WT_SIZET_FMT, peak,
      cache_size);

    /* The pages must have been read and evicted, or the bound proves nothing. */
    testutil_assert(trimmed > 0);
    testutil_assert(evicted > 0);

    testutil_cleanup(opts);
    return (EXIT_SUCCESS);
#endif
}
