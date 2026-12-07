#!/bin/bash
# Compare wtperf throughput between two Release builds, e.g. develop and the hot/cold layout.
#
# Builds are interleaved within each repetition so machine drift lands on both equally, and every
# run starts from a copy of the same populated database. Worker counts are below the core count
# of the 16 core host this was run on, at 16 workers the same binary gave bimodal results.
#
# Usage: BASE=<build dir> NEW=<build dir> DIR=<scratch dir> [REPS=n] bench.sh
P=$(cd "$(dirname "$0")" && pwd)
declare -A T C B
B[base]=$BASE; B[new]=$NEW
T[readonly]="((count=12,reads=1))";                    C[readonly]="cache_size=2G,statistics=(fast)"
T[update]="((count=6,reads=1),(count=6,updates=1))";   C[update]="cache_size=2G,statistics=(fast)"
T[evict]="((count=8,reads=1),(count=4,updates=1))";    C[evict]="cache_size=50M,eviction=(threads_max=4),statistics=(fast)"
if [ ! -d $DIR/db-base ]; then
  mkdir -p $DIR/db-base
  $BASE/bench/wtperf/wtperf -h $DIR/db-base -O $P/workloads/bench_populate.wtperf > $DIR/pop.log 2>&1 || exit 1
fi
for rep in $(seq ${REPS:-4}); do
  for wl in readonly update evict; do
    for b in base new; do
      h=$DIR/db-run; rm -rf $h; cp -r $DIR/db-base $h; sync
      ${B[$b]}/bench/wtperf/wtperf -h $h -O $P/workloads/bench_readonly.wtperf \
        -o "create=false,warmup=5,run_time=12,checkpoint_threads=1,checkpoint_interval=5,threads=${T[$wl]},conn_config=\"${C[$wl]}\"" > $DIR/last.log 2>&1
      rc=$?
      echo "$wl $b rep$rep rc=$rc $(grep -E 'Executed [0-9]+ (read|update) operations' $h/test.stat | sed -E 's/Executed ([0-9]+) (read|update) operations \([0-9]+%\) ([0-9]+) ops\/sec/\2=\3/' | tr '\n' ' ')" >> $DIR/results.txt
    done
  done
done
rm -rf $DIR/db-run
