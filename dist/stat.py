#!/usr/bin/env python3

# Read the source files and output the statistics #defines plus the
# initialize and refresh code.

from collections import defaultdict
import re
import os, sys, textwrap
from dist import compare_srcfile, format_srcfile
from operator import attrgetter
from common_functions import filter_if_fast

if not [f for f in filter_if_fast([
            "../dist/dist.py",
            "../dist/stat_data.py",
            "../src/include/stat.h",
            "../src/include/wiredtiger.h.in",
            "../src/support/stat.c",
        ], prefix="../")]:
    sys.exit(0)

# Read the source files.
from stat_data import dsrc_stats, conn_stats, conn_dsrc_stats, session_stats

##########################################
# Check for duplicate stat descriptions:
# Duplicate stat descriptions within a category are not allowed.
# The list must be sorted by description.
##########################################
def check_unique_description(sorted_list):
    temp = ""
    for i in sorted_list:
        if temp == i.desc:
            raise Exception(f"ERROR: repeated stat description in - '{i.desc}'")
        temp = i.desc

##########################################
# Check the description format.
# Removes prefix from description before checking.
# Checks for leading/trailing whitespace, newlines, and leading/trailing punctuation.
##########################################
def check_description_format(stat):
    desc = stat.desc.split(': ', 1)[1]
    if desc != desc.strip():
        raise Exception(
            f"ERROR: {stat.name} description has leading or trailing whitespace - '{desc}'")
    if '\n' in desc:
        raise Exception(f"ERROR: {stat.name} description contains newline - '{desc}'")
    punctuation = ('.', ',', ';', ':', '!', '?')
    if desc.startswith(punctuation) or desc.endswith(punctuation):
        raise Exception(
            f"ERROR: {stat.name} description has leading or trailing punctuation - '{desc}'")

##########################################
# Remove trailing digits for a string.
##########################################
def remove_suffix_digits(str):
    return re.sub(r'\d+$', '', str)

##########################################
# Check the OTel type of a statistic.
# At most one valid otel_ flag may be set; no flag means otel_none.
##########################################
OTEL_TYPES = ('otel_counter', 'otel_gauge', 'otel_histogram', 'otel_none')

def check_otel_type(stat):
    if stat.otel_type not in OTEL_TYPES:
        raise Exception(f"ERROR: {stat.name} has invalid OTel type '{stat.otel_type}', " \
                f"expected one of {', '.join(OTEL_TYPES)}")

##########################################
# Check an OTel counter is not exempt from clearing. A cursor configured with otel_counters always
# clears, so no counter may have the no_clear flag.
##########################################
def check_otel_counter_clears(stat):
    if stat.otel_type == 'otel_counter' and 'no_clear' in stat.flags:
        raise Exception(f"ERROR: {stat.name} is an OTel counter and must not have the " \
                "no_clear flag")

##########################################
# For each stat subclass check the names are sorted in alphabetical order.
##########################################
def check_name_sorted(stat_list):
    stat_dict = defaultdict(list)
    for stat in stat_list:
        stat_dict[type(stat)].append(stat)
    for stat_type, stats in stat_dict.items():
        # In alphabetical order, stat_name_100 comes before stat_name_50.
        # For this reason, remove any numerical suffix before sorting the stats.
        # Print an error if the stats are not sorted correctly.
        sorted_stats = sorted(stats, key=lambda stat: remove_suffix_digits(stat.name))
        for sorted_stat, stat in zip(sorted_stats, stats):
            if sorted_stat.name != stat.name:
                raise Exception(f"ERROR: {stat_type.__name__} not sorted alphabetically by name, " \
                      f"expected '{sorted_stat.name}' but found '{stat.name}'")

##########################################
# Check the hot flag. Hot data-source statistics have a copy in every statistics slot of every open
# btree, so the flag is only valid on a data-source counter and the number of them is capped.
##########################################
DSRC_HOT_MAX = 128

def is_hot(stat):
    return 'hot' in stat.flags.split(',')

def check_hot(not_dsrc_lists, dsrc_lists):
    for stat_list in not_dsrc_lists:
        for stat in stat_list:
            if is_hot(stat):
                raise Exception(f"ERROR: {stat.name} has the hot flag, which is only valid on a " \
                        "data-source statistic")
    hot = [stat for stat_list in dsrc_lists for stat in stat_list if is_hot(stat)]
    for stat in hot:
        for flag in ('cache_walk', 'tree_walk', 'max_aggregate'):
            if flag in stat.flags.split(','):
                raise Exception(f"ERROR: {stat.name} has the hot flag but is a {flag} statistic, " \
                        "which is set and not counted")
    if len(hot) > DSRC_HOT_MAX:
        raise Exception(f"ERROR: {len(hot)} data-source statistics have the hot flag, the limit " \
                f"is {DSRC_HOT_MAX}. Do not set the flag on a new statistic, it is assigned from " \
                "measured update counts")

all_stat_list = [conn_dsrc_stats, conn_stats, dsrc_stats, session_stats]
check_hot([conn_stats, session_stats], [dsrc_stats, conn_dsrc_stats])
for stat_list in all_stat_list:
    for stat in stat_list:
        check_description_format(stat)
        check_otel_type(stat)
        check_otel_counter_clears(stat)
    check_name_sorted(stat_list)

conn_dsrc_stats.sort(key=attrgetter('desc'))
conn_stats.sort(key=attrgetter('desc'))
dsrc_stats.sort(key=attrgetter('desc'))
session_stats.sort(key=attrgetter('desc'))

check_unique_description(conn_dsrc_stats)
check_unique_description(conn_stats)
check_unique_description(dsrc_stats)
check_unique_description(session_stats)

# Statistic categories need to be sorted in order to generate a valid statistics JSON file.
sorted_conn_stats = conn_stats
sorted_conn_stats.extend(conn_dsrc_stats)
sorted_conn_stats = sorted(sorted_conn_stats, key=attrgetter('desc'))
sorted_dsrc_statistics = dsrc_stats
sorted_dsrc_statistics.extend(conn_dsrc_stats)
sorted_dsrc_statistics = sorted(sorted_dsrc_statistics, key=attrgetter('desc'))

# The data-source structure has the hot statistics first, so that a statistics slot holding only
# the hot statistics is a prefix of the structure. Statistics keys keep the sorted order.
dsrc_hot_statistics = [l for l in sorted_dsrc_statistics if is_hot(l)]
dsrc_layout = dsrc_hot_statistics + [l for l in sorted_dsrc_statistics if not is_hot(l)]

def print_struct(title, name, base, stats, hot_count=None):
    '''Print the structures for the stat.h file.'''
    f.write('/*\n')
    f.write(' * Statistics entries for ' + title + '.\n')
    f.write(' */\n')
    f.write('#define\tWT_' + name.upper() + '_STATS_BASE\t' + str(base) + '\n')
    if hot_count != None:
        f.write('/* The leading hot statistics have a copy per slot, the rest a single copy. */\n')
        f.write('#define\tWT_STAT_' + name.upper() + '_HOT_COUNT\t' + str(hot_count) + '\n')
    f.write('struct __wt_' + name + '_stats {\n')

    for l in stats:
        f.write('\tint64_t ' + l.name + ';\n')
    f.write('};\n\n')

# Update the #defines in the stat.h file.
tmp_file = '__tmp_stat' + str(os.getpid())
f = open(tmp_file, 'w')
skip = 0
for line in open('../src/include/stat.h', 'r'):
    if not skip:
        f.write(line)
    if line.count('Statistics section: END'):
        f.write(line)
        skip = 0
    elif line.count('Statistics section: BEGIN'):
        f.write('\n')
        skip = 1
        print_struct('connections', 'connection', 1000, sorted_conn_stats)
        print_struct('data sources', 'dsrc', 2000, dsrc_layout, len(dsrc_hot_statistics))
        print_struct('session', 'session', 4000, session_stats)
f.close()
format_srcfile(tmp_file)
compare_srcfile(tmp_file, '../src/include/stat.h')

def print_defines_one(capname, base, stats):
    for v, l in enumerate(stats, base):
        desc = l.desc
        if 'cache_walk' in l.flags:
            desc += \
                ', only reported if cache_walk or all statistics are enabled'
        if 'tree_walk' in l.flags:
            desc += ', only reported if tree_walk or all statistics are enabled'
        if l.otel_type != 'otel_none':
            desc += ', OTel type: ' + l.otel_type
        if len(textwrap.wrap(desc, 70)) > 1:
            f.write('/*!\n')
            f.write(' * %s\n' % '\n * '.join(textwrap.wrap(desc, 70)))
            f.write(' */\n')
        else:
            f.write('/*! %s */\n' % desc)
        #f.write('/*! %s */\n' % '\n * '.join(textwrap.wrap(desc, 70)))
        f.write('#define\tWT_STAT_' + capname + '_' + l.name.upper() + "\t" *
            max(1, 6 - int((len('WT_STAT_' + capname + '_' + l.name)) / 8)) +
            str(v) + '\n')

def print_defines():
    '''Print the #defines for the wiredtiger.h.in file.'''
    f.write('''
/*!
 * @name Connection statistics
 * @anchor statistics_keys
 * @anchor statistics_conn
 * Statistics are accessed through cursors with \\c "statistics:" URIs.
 * Individual statistics can be queried through the cursor using the following
 * keys.  See @ref data_statistics for more information.
 * @{
 */
''')
    print_defines_one('CONN', 1000, sorted_conn_stats)
    f.write('''
/*!
 * @}
 * @name Statistics for data sources
 * @anchor statistics_dsrc
 * @{
 */
''')
    print_defines_one('DSRC', 2000, sorted_dsrc_statistics)
    f.write('''
/*!
 * @}
 * @name Statistics for session
 * @anchor statistics_session
 * @{
 */
''')
    print_defines_one('SESSION', 4000, session_stats)
    f.write('/*! @} */\n')

# Update the #defines in the wiredtiger.h.in file.
tmp_file = '__tmp_stat' + str(os.getpid())
f = open(tmp_file, 'w')
skip = 0
for line in open('../src/include/wiredtiger.h.in', 'r'):
    if not skip:
        f.write(line)
    if line.count('Statistics section: END'):
        f.write(line)
        skip = 0
    elif line.count('Statistics section: BEGIN'):
        f.write(' */\n')
        skip = 1
        print_defines()
        f.write('/*\n')
f.close()
compare_srcfile(tmp_file, '../src/include/wiredtiger.h.in')

def print_func(name, handle, statlist, capname=None):
    '''Print the structures/functions for the stat.c file.'''
    f.write('\n')
    f.write('static const char * const __stats_' + name + '_desc[] = {\n')
    for l in statlist:
        f.write('\t"' + l.desc + '",\n')
    f.write('};\n')

    f.write('''
int
__wt_stat_''' + name + '''_desc(WT_CURSOR_STAT *cst, int slot, const char **p)
{
\tWT_UNUSED(cst);
\t*p = __stats_''' + name + '''_desc[slot];
\treturn (0);
}
''')

    # The data-source structure is not in key order, map a key to its place in the structure.
    if name == 'dsrc':
        f.write('\nstatic const uint16_t __stats_dsrc_key_offset[] = {\n')
        for l in statlist:
            f.write('\t(uint16_t)(offsetof(WT_DSRC_STATS, ' + l.name + ') / sizeof(int64_t)),\n')
        f.write('};\n')
        f.write('''
int
__wt_stat_dsrc_key_offset(int slot)
{
\treturn ((int)__stats_dsrc_key_offset[slot]);
}
''')

    # Per OTel type, the sorted statistics keys, so a cursor can step between that type's
    # statistics without visiting the others.
    var = '__stats_' + name + '_otel_'
    prefix = 'WT_STAT_' + (capname if capname else name.upper()) + '_'
    for otel_type in OTEL_TYPES:
        keys = [prefix + l.name.upper() for l in statlist if l.otel_type == otel_type]
        if not keys:
            continue
        array = var + otel_type[len('otel_'):] + ('s' if otel_type != 'otel_none' else '')
        f.write('\nstatic const int ' + array + '[] = {\n')
        for key in keys:
            f.write('\t' + key + ',\n')
        f.write('};\n')

    f.write('''
int
__wt_stat_''' + name + '''_otel_keys(uint32_t otel_flag, const int **keysp, u_int *countp)
{
\tswitch (otel_flag) {
''')
    for otel_type in OTEL_TYPES:
        plural = 's' if otel_type != 'otel_none' else ''
        flag = 'WT_STAT_' + otel_type.upper() + plural.upper()
        array = var + otel_type[len('otel_'):] + plural
        f.write('\tcase ' + flag + ':\n')
        if any(l.otel_type == otel_type for l in statlist):
            f.write('\t\t*keysp = ' + array + ';\n')
            f.write('\t\t*countp = WT_ELEMENTS(' + array + ');\n')
        else:
            f.write('\t\t*keysp = NULL;\n')
            f.write('\t\t*countp = 0;\n')
        f.write('\t\tbreak;\n')
    f.write('''\tdefault:
\t\treturn (EINVAL);
\t}
\treturn (0);
}
''')

    f.write('''
void
__wt_stat_''' + name + '_init_single(WT_' + name.upper() + '''_STATS *stats)
{
\tmemset(stats, 0, sizeof(*stats));
}
''')

    if name == 'dsrc':
        f.write('''
int
__wt_stat_dsrc_init(WT_SESSION_IMPL *session, WT_DATA_HANDLE *handle)
{
\tsize_t hot_size;
\tint i;

\t/*
\t * The first slot holds every statistic. The others hold only the hot statistics, which lead
\t * the structure, so a cold statistic must never be accessed through them.
\t */
\thot_size = WT_STAT_DSRC_HOT_COUNT * sizeof(int64_t);
#ifdef WT_STAT_DSRC_SEPARATE_SLOTS
\tWT_RET(__wt_calloc(session, 1, sizeof(WT_DSRC_STATS), &handle->stat_array));
\thandle->stats[0] = handle->stat_array;
\tfor (i = 1; i < WT_STAT_DSRC_COUNTER_SLOTS; ++i)
\t\tWT_RET(__wt_calloc(session, 1, hot_size, &handle->stats[i]));
#else
\tint64_t *slot;

\tWT_RET(__wt_calloc(session, 1,
\t    sizeof(WT_DSRC_STATS) + (WT_STAT_DSRC_COUNTER_SLOTS - 1) * hot_size, &handle->stat_array));
\thandle->stats[0] = handle->stat_array;
\tslot = (int64_t *)handle->stat_array + sizeof(WT_DSRC_STATS) / sizeof(int64_t);
\tfor (i = 1; i < WT_STAT_DSRC_COUNTER_SLOTS; ++i, slot += WT_STAT_DSRC_HOT_COUNT)
\t\thandle->stats[i] = (WT_DSRC_STATS *)slot;
#endif
\treturn (0);
}

void
__wt_stat_dsrc_discard(WT_SESSION_IMPL *session, WT_DATA_HANDLE *handle)
{
#ifdef WT_STAT_DSRC_SEPARATE_SLOTS
\tint i;

\tfor (i = 1; i < WT_STAT_DSRC_COUNTER_SLOTS; ++i)
\t\t__wt_free(session, handle->stats[i]);
#endif
\t__wt_free(session, handle->stat_array);
}
''')
    elif handle != None:
        f.write('''
int
__wt_stat_''' + name + '''_init(
    WT_SESSION_IMPL *session, ''' + handle + ''' *handle)
{
\tint i;

\tWT_RET(__wt_calloc(session, (size_t)WT_STAT_''' + capname + '''_COUNTER_SLOTS,
\t    sizeof(*handle->stat_array), &handle->stat_array));

\tfor (i = 0; i < WT_STAT_''' + capname + '''_COUNTER_SLOTS; ++i) {
\t\thandle->stats[i] = &handle->stat_array[i];
\t\t__wt_stat_''' + name + '''_init_single(handle->stats[i]);
\t}
\treturn (0);
}

void
__wt_stat_''' + name + '''_discard(
    WT_SESSION_IMPL *session, ''' + handle + ''' *handle)
{
\t__wt_free(session, handle->stat_array);
}
''')

    # Each OTel type has its own clearing function, so clearing everything and clearing one type
    # share a single copy of every statistic.
    clear_funcs = {}
    for otel_type in OTEL_TYPES:
        typed = [l for l in statlist if l.otel_type == otel_type]
        if not typed:
            continue
        func = '__stat_' + name + '_clear_' + otel_type[len('otel_'):] + \
            ('s' if otel_type != 'otel_none' else '')
        clear_funcs[otel_type] = func
        f.write('\nstatic void\n' + func + '(WT_' + name.upper() + '_STATS *stats)\n{\n')
        if all('no_clear' in l.flags for l in typed):
            f.write('\tWT_UNUSED(stats);\n\n')
        for l in typed:
            # no_clear: don't clear the value.
            if 'no_clear' in l.flags:
                f.write('\t/* not clearing ' + l.name + ' */\n')
            else:
                f.write('\tstats->' + l.name + ' = 0;\n')
        f.write('}\n')

    # Clear the statistics that have been exposed by the cursor.
    f.write('''
void
__wt_stat_''' + name + '_clear_single(WT_' + name.upper() + '''_STATS *stats, uint32_t otel_flag)
{
\tswitch (otel_flag) {
''')
    for otel_type in OTEL_TYPES:
        plural = 's' if otel_type != 'otel_none' else ''
        f.write('\tcase WT_STAT_' + otel_type.upper() + plural.upper() + ':\n')
        if otel_type in clear_funcs:
            f.write('\t\t' + clear_funcs[otel_type] + '(stats);\n')
        f.write('\t\treturn;\n')
    f.write('\tdefault:\n\t\tbreak;\n\t}\n\n')
    for func in clear_funcs.values():
        f.write('\t' + func + '(stats);\n')
    f.write('}\n')

    if name == 'dsrc':
        # Slots other than the first only hold the hot statistics.
        hot_clear_funcs = {}
        for otel_type in OTEL_TYPES:
            typed = [l for l in statlist if l.otel_type == otel_type and is_hot(l)]
            if not typed:
                continue
            func = '__stat_dsrc_clear_hot_' + otel_type[len('otel_'):] + \
                ('s' if otel_type != 'otel_none' else '')
            hot_clear_funcs[otel_type] = func
            f.write('\nstatic void\n' + func + '(WT_DSRC_STATS *stats)\n{\n')
            if all('no_clear' in l.flags for l in typed):
                f.write('\tWT_UNUSED(stats);\n\n')
            for l in typed:
                if 'no_clear' in l.flags:
                    f.write('\t/* not clearing ' + l.name + ' */\n')
                else:
                    f.write('\tstats->' + l.name + ' = 0;\n')
            f.write('}\n')

        f.write('''
static void
__stat_dsrc_clear_hot(WT_DSRC_STATS *stats, uint32_t otel_flag)
{
\tswitch (otel_flag) {
''')
        for otel_type in OTEL_TYPES:
            plural = 's' if otel_type != 'otel_none' else ''
            f.write('\tcase WT_STAT_' + otel_type.upper() + plural.upper() + ':\n')
            if otel_type in hot_clear_funcs:
                f.write('\t\t' + hot_clear_funcs[otel_type] + '(stats);\n')
            f.write('\t\treturn;\n')
        f.write('\tdefault:\n\t\tbreak;\n\t}\n\n')
        if not hot_clear_funcs:
            f.write('\tWT_UNUSED(stats);\n')
        for func in hot_clear_funcs.values():
            f.write('\t' + func + '(stats);\n')
        f.write('}\n')

        f.write('''
void
__wt_stat_dsrc_clear_all(WT_DSRC_STATS **stats, uint32_t otel_flag)
{
\tu_int i;

\t__wt_stat_dsrc_clear_single(stats[0], otel_flag);
\tfor (i = 1; i < WT_STAT_DSRC_COUNTER_SLOTS; ++i)
\t\t__stat_dsrc_clear_hot(stats[i], otel_flag);
}
''')
    elif name != 'session':
        f.write('''
void
__wt_stat_''' + name + '_clear_all(WT_' + name.upper() + '''_STATS **stats, uint32_t otel_flag)
{
\tu_int i;

\tfor (i = 0; i < WT_STAT_''' + capname + '''_COUNTER_SLOTS; ++i)
\t\t__wt_stat_''' + name + '''_clear_single(stats[i], otel_flag);
}
''')

    # Single structure aggregation is currently only used by data sources.
    if name == 'dsrc':
        f.write('''
void
__wt_stat_''' + name + '''_aggregate_single(
    WT_''' + name.upper() + '_STATS *from, WT_' + name.upper() + '''_STATS *to)
{
''')
        for l in statlist:
            if 'max_aggregate' in l.flags:
                o = '\tif (from->' + l.name + ' > to->' + l.name + ')\n' +\
                    '\t\tto->' + l.name + ' = from->' + l.name + ';\n'
            else:
                o = '\tto->' + l.name + ' += from->' + l.name + ';\n'
                if len(o) > 72:         # Account for the leading tab.
                    o = o.replace(' += ', ' +=\n\t    ')
            f.write(o)
        f.write('}\n')

    if name != 'session':
        f.write('''
void
__wt_stat_''' + name + '''_aggregate(
    WT_''' + name.upper() + '_STATS **from, WT_' + name.upper() + '''_STATS *to)
{
''')
        # Connection level aggregation does not currently have any computation
        # of a maximum value; I'm leaving in support for it, but don't declare
        # a temporary variable until it's needed.
        for l in statlist:
            if 'max_aggregate' in l.flags:
                f.write('\tint64_t v;\n\n')
                break;
        for l in statlist:
            if 'max_aggregate' in l.flags:
                o = '\tif ((v = WT_STAT_' + capname + '_READ(from, ' + l.name + ')) > ' +\
                    'to->' + l.name + ')\n'
                if len(o) > 72:             # Account for the leading tab.
                    o = o.replace(' > ', ' >\n\t    ')
                o +='\t\tto->' + l.name + ' = v;\n'
            else:
                o = '\tto->' + l.name + ' += WT_STAT_' + capname + '_READ(from, ' + l.name +\
                    ');\n'
                if len(o) > 72:             # Account for the leading tab.
                    o = o.replace(' += ', ' +=\n\t    ')
            f.write(o)
        f.write('}\n')

# Write the stat initialization and refresh routines to the stat.c file.
f = open(tmp_file, 'w')
f.write('/* DO NOT EDIT: automatically built by dist/stat.py. */\n\n')
f.write('#include "wt_internal.h"\n')

print_func('dsrc', 'WT_DATA_HANDLE', sorted_dsrc_statistics, 'DSRC')
print_func('connection', 'WT_CONNECTION_IMPL', sorted_conn_stats, 'CONN')
print_func('session', None, session_stats)
f.close()
format_srcfile(tmp_file)
compare_srcfile(tmp_file, '../src/support/stat.c')
