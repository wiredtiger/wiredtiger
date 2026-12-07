#!/bin/bash
# Compare wtperf throughput across builds with different hot set sizes.
#
# Expects one Release build per size in $WT/build-k<K>, configured with
# -DCMAKE_C_FLAGS="-DWT_DSRC_HOT_K=<K>" (100000 keeps every statistic per slot, 0 shares them all),
# and a database populated once with workloads/bench_populate.wtperf in $DIR/db-base.
#
# Builds are interleaved within each repetition so machine drift lands on every variant equally.
# Worker counts are below the core count of the 16 core host this was run on, at 16 workers the
# same binary gave bimodal results.
#
# Usage: WT=<repo root> DIR=<scratch dir> bench.sh
P=$(cd "$(dirname "$0")" && pwd)
declare -A T C
T[update]="((count=6,reads=1),(count=6,updates=1))";   C[update]="cache_size=2G,statistics=(fast)"
T[evict]="((count=8,reads=1),(count=4,updates=1))";    C[evict]="cache_size=50M,eviction=(threads_max=4),statistics=(fast)"
for rep in 1 2 3 4; do
  for wl in update evict; do
    for k in 100000 64 32; do
      h=$DIR/db-run; rm -rf $h; cp -r $DIR/db-base $h; sync
      $WT/build-k$k/bench/wtperf/wtperf -h $h -O $P/workloads/bench_readonly.wtperf \
        -o "create=false,warmup=5,run_time=12,checkpoint_threads=1,checkpoint_interval=5,threads=${T[$wl]},conn_config=\"${C[$wl]}\"" > $DIR/last.log 2>&1
      rc=$?
      echo "$wl k$k rep$rep rc=$rc $(grep -E 'Executed [0-9]+ (read|update) operations' $h/test.stat | sed -E 's/Executed ([0-9]+) (read|update) operations \([0-9]+%\) ([0-9]+) ops\/sec/\2=\3/' | tr '\n' ' ')" >> $DIR/results.txt
    done
  done
done
rm -rf $DIR/db-run
