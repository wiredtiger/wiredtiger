/*-
 * Copyright (c) 2014-present MongoDB, Inc.
 * Copyright (c) 2008-2014 WiredTiger, Inc.
 *	All rights reserved.
 *
 * See the file LICENSE for redistribution information.
 */

#include "format.h"

#ifndef _WIN32
#include <dirent.h>

/*
 * __disk_size --
 *     Measure the space allocated under a directory.
 */
static uint64_t
__disk_size(const char *path)
{
    struct dirent *entry;
    struct stat sb;
    DIR *dir;
    uint64_t bytes;
    char name[PATH_MAX];

    if ((dir = opendir(path)) == NULL) {
        if (errno == ENOENT)
            return (0);
        testutil_die(errno, "opendir: %s", path);
    }

    bytes = 0;
    for (;;) {
        errno = 0;
        if ((entry = readdir(dir)) == NULL) {
            if (errno != 0)
                testutil_die(errno, "readdir: %s", path);
            break;
        }
        if (strcmp(entry->d_name, ".") == 0 || strcmp(entry->d_name, "..") == 0)
            continue;

        testutil_snprintf(name, sizeof(name), "%s/%s", path, entry->d_name);
        if (lstat(name, &sb) != 0) {
            /* Logs and backup files can disappear during the walk. */
            if (errno == ENOENT)
                continue;
            testutil_die(errno, "cannot stat %s", name);
        }
        bytes += (uint64_t)sb.st_blocks * 512;
        if (S_ISDIR(sb.st_mode))
            bytes += __disk_size(name);
    }
    testutil_assert_errno(closedir(dir) == 0);
    return (bytes);
}
#endif

/*
 * disk_budget_check --
 *     Return true if the completed phase used up the run's disk budget.
 */
bool
disk_budget_check(const char *phase)
{
#ifdef _WIN32
    WT_UNUSED(phase);
    return (false);
#else
    uint64_t budget, used;

    if (GV(RUNS_DISK_BUDGET_MB) == 0)
        return (false);

    budget = MEGABYTE((uint64_t)GV(RUNS_DISK_BUDGET_MB));
    used = __disk_size(g.home);
    if (used < budget)
        return (false);

    fprintf(stderr,
      "%s: disk budget reached after %s: used=%" PRIu64 ", budget=%" PRIu64 " bytes\n", progname,
      phase, used, budget);
    return (true);
#endif
}
