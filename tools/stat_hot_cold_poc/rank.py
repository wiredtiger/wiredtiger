#!/usr/bin/env python3
"""
Order the data source statistics from hottest to coldest across a set of workloads.

Each workload is reduced to the share of its own updates that each statistic takes, so a long run
does not outweigh a short one. The ordering is greedy on the worst case: find the workload with
the largest share of updates still landing on cold statistics, and promote its busiest cold
statistic. The first K entries are the hot set of size K. It is a greedy ordering, not an optimal
one. The printed curve is memory per btree against the worst-case cold share.

Usage: rank.py OUT.json HITS_DIR...
"""
import json, os, sys
from analyze import load_attempts, NAMES

N = len(NAMES)
SLOTS = 23

def kib(hot):
    return 8 * (hot * SLOTS + (N - hot)) / 1024

out = sys.argv[1]
W = {os.path.basename(d.rstrip('/')): load_attempts(d) for d in sys.argv[2:]}
W = {k: v for k, v in W.items() if v}
total = {k: sum(v.values()) for k, v in W.items()}
hot, hot_set = [], set()

def cold_share(workload):
    return sum(n for f, n in W[workload].items() if f not in hot_set) / total[workload]

curve = []
while True:
    worst = max(W, key=cold_share)
    curve.append((len(hot), cold_share(worst), worst))
    candidates = [(n, f) for f, n in W[worst].items() if f not in hot_set]
    if not candidates:
        break
    f = max(candidates)[1]
    hot.append(f)
    hot_set.add(f)

json.dump(hot, open(out, 'w'))
print(f'{N} statistics, {len(hot)} updated in at least one of {len(W)} workloads')
for k in (0, 16, 32, 48, 64, 80, 96, 112, 128, 160, len(hot)):
    if k < len(curve):
        h, share, w = curve[k]
        print(f'hot={h:3d}  {kib(h):5.1f} KiB/btree ({100 * kib(h) / kib(N):3.0f}% of today)  '
              f'worst-case share of updates on the cold copy: {100 * share:8.4f}% ({w})')
