#!/usr/bin/env python3
"""
Check the hot flags in dist/stat_data.py against measured update counts.

Fails in both directions, naming the statistics:
  - a cold statistic takes more than COLD_MAX of the updates in some workload, flag it hot.
  - a hot statistic is at least MARGIN times less busy than a cold one, swap the flags. Only cold
    statistics above FLOOR are considered, so an idle hot statistic is not reported while there
    is nothing better to replace it with.

A statistic's busyness is its largest share of the updates in any one workload.

Usage: check.py HITS_DIR...
"""
import os, sys
from analyze import load_attempts, NAMES, HOT

COLD_MAX = 0.005
MARGIN = 10
FLOOR = 0.0005

share = {name: (0.0, None) for name in NAMES}
worst_cold = (0.0, None)
for d in sys.argv[1:]:
    workload = os.path.basename(d.rstrip('/'))
    attempts = load_attempts(d)
    total = sum(attempts.values())
    if total == 0:
        continue
    for name, n in attempts.items():
        share[name] = max(share[name], (n / total, workload))
    cold = sum(n for name, n in attempts.items() if name not in HOT) / total
    worst_cold = max(worst_cold, (cold, workload))

failed = False
cold = sorted(((s, w, name) for name, (s, w) in share.items() if name not in HOT), reverse=True)
for s, w, name in cold:
    if s > COLD_MAX:
        failed = True
        print(f'{name} is cold but takes {100 * s:.2f}% of the updates in {w}, add the hot flag')

hot = sorted((s, name) for name, (s, _) in share.items() if name in HOT)
for (hs, hname), (cs, cw, cname) in zip(hot, cold):
    if cs < FLOOR or cs < MARGIN * max(hs, 1e-9):
        break
    failed = True
    print(f'{hname} is hot at {100 * hs:.4f}% of the updates in its busiest workload, {cname} is '
          f'cold at {100 * cs:.4f}% in {cw}, swap the flags')

print(f'{len(HOT)} hot statistics, worst case {100 * worst_cold[0]:.4f}% of updates on the cold '
      f'copy ({worst_cold[1]})')
sys.exit(1 if failed else 0)
