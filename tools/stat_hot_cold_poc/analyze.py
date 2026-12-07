#!/usr/bin/env python3
"""
Summarise the per-statistic update tallies written by a build with -DWT_DSRC_HITS.

A process linked against that build writes $WT_DSRC_HITS_DIR/hits.<pid> on exit, one line per
non-zero counter: "<kind> <field offset> <count>". Kinds:
    0   increment or decrement that landed in a data source statistics array
    1   set
    2   increment or decrement dropped because the session's handle has no array
    3   increment or decrement dropped because the session has no handle

Usage: [TOP=n] analyze.py HITS_DIR...
"""
import glob, os, re, sys
from collections import defaultdict

STAT_H = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', 'src', 'include', 'stat.h')

def field_names():
    names, on = [], False
    for line in open(STAT_H):
        if line.startswith('struct __wt_dsrc_stats {'):
            on = True
            continue
        if on:
            if line.startswith('};'):
                break
            m = re.match(r'\s+int64_t (\w+);', line)
            if m:
                names.append(m.group(1))
    return names

NAMES = field_names()

def load_kinds(d):
    kinds = [defaultdict(int) for _ in range(4)]
    for f in glob.glob(os.path.join(d, 'hits.*')):
        for line in open(f):
            kind, off, n = (int(x) for x in line.split())
            kinds[kind][NAMES[off]] += n
    return kinds

def load_attempts(d):
    """
    Updates that landed plus those dropped because the handle has no array. Layered handles have
    no array today, so the dropped updates are what a hot set has to cover once they do.
    """
    kinds = load_kinds(d)
    out = defaultdict(int)
    for k in (0, 2):
        for f, n in kinds[k].items():
            out[f] += n
    return out

def cover(counts, pct):
    total = sum(counts.values())
    acc = 0
    for i, (_, n) in enumerate(sorted(counts.items(), key=lambda x: -x[1]), 1):
        acc += n
        if acc >= total * pct:
            return i
    return len(counts)

if __name__ == '__main__':
    top = int(os.environ.get('TOP', '0'))
    for d in sys.argv[1:]:
        kinds = load_kinds(d)
        attempts = load_attempts(d)
        total = sum(attempts.values())
        dropped = sum(kinds[2].values())
        print(f'{os.path.basename(d.rstrip("/")):16s} attempts={total:>13,d} dropped={100 * dropped / total:5.1f}% '
              f'fields={len(attempts):3d} set_fields={len(kinds[1]):3d}  fields for 90%={cover(attempts, .90):3d} '
              f'99%={cover(attempts, .99):3d} 99.9%={cover(attempts, .999):3d} 99.99%={cover(attempts, .9999):3d}')
        acc = 0
        for name, n in sorted(attempts.items(), key=lambda x: -x[1])[:top]:
            acc += n
            print(f'    {name:55s} {n:>13,d} {100 * n / total:6.2f}% cum {100 * acc / total:6.2f}% '
                  f'dropped {100 * kinds[2].get(name, 0) / n:5.1f}%')
