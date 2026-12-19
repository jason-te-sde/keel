#!/bin/sh
# Second pass, 2026-12-19: the four histories e5 skipped. In e5, history() assigns the global
# $dir that e5 itself uses, so every history after the first read its schedule from a path
# under the previous run's directory and exited. Same commands as history(), correct paths.
cd /root/keel
export D1=10.120.0.7 D2=10.120.0.8 D3=10.120.0.9
R=/root/keel/results/a-retest/e4
run() {
  out=$1 sched=$2
  shift 2
  scripts/cluster/cluster.sh reset && scripts/cluster/cluster.sh bench --mix=get:5,put:4,cas:1 \
    --workers=12 --keys=32 --value-bytes=16 --duration=120 --schedule="$sched" --protect=3 --check \
    --out="$out" "$@" > /dev/null || echo "$(basename "$out") exited $?"
}
date -u +start=%Y-%m-%dT%H:%M:%SZ
run $R/h2-partitions-s2 $R/partitions.schedule --seed=2
run $R/h2-partitions-s3 $R/partitions.schedule --seed=3
run $R/h1-kills-s1 $R/kills.schedule --seed=1
run $R/h3-stale-control-s1 $R/partitions.schedule --seed=1 --read=stale
date -u +end=%Y-%m-%dT%H:%M:%SZ
