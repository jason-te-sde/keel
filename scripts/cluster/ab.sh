#!/bin/sh
# Drives docs/measurements/2026-12-cluster-ab-protocol.md: the sending fix of #86 measured as an A/B
# on one set of machines.
#
# Runs as root on d3, from a full clone of this repository, after setup-host.sh on every machine and
# `cluster.sh deploy a`, with D1, D2 and D3 set as for cluster.sh.
#
#   ab.sh build    build B0 and B1 in worktrees of their own; server jars go to /opt/keel/ab/
#   ab.sh hosts    CPU, kernel, an O_DSYNC write test and round trips, for every machine
#   ab.sh run      the six blocks in the registered order; results under results/ab/
set -eu

: "${D1:?private address of d1}" "${D2:?private address of d2}" "${D3:?private address of d3}"
here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../.." && pwd)
cluster="$here/cluster.sh"
jars=/opt/keel/ab
results="$repo/results/ab"

# B0 is the first parent of #86 and B1 is #86: the only shipped code between them is the sending path.
B0=a9b99951d6c567b74531e5d0bb415bed238f7a43
B1=19ebd1554feb71416457a4c3af8edcf101d4003a
ORDER="b0 b1 b1 b0 b0 b1"

ssh_to() {
  host=$1
  shift
  ssh -o BatchMode=yes -o StrictHostKeyChecking=accept-new "root@$host" "$@"
}

now() { date -u +%Y-%m-%dT%H:%M:%SZ; }

build() {
  mkdir -p "$jars"
  : > "$jars/builds.txt"
  for build_name in b0 b1; do
    if [ "$build_name" = b0 ]; then commit=$B0; else commit=$B1; fi
    tree=/root/ab-$build_name
    [ -d "$tree" ] || git -C "$repo" worktree add --detach "$tree" "$commit"
    (cd "$tree" && mvn -B -ntp -q package -DskipTests)
    cp "$tree/keel-node/target/keel.jar" "$jars/$build_name.jar"
    echo "$build_name $(git -C "$tree" rev-parse HEAD) keel.jar $(sha256sum "$jars/$build_name.jar" | cut -d' ' -f1)" \
      >> "$jars/builds.txt"
  done
  # One client for every run of both builds, the one cluster.sh bench starts.
  cp /root/ab-b1/keel-bench/target/keel-bench.jar "$repo/keel-bench/target/keel-bench.jar"
  echo "client $B1 keel-bench.jar $(sha256sum "$repo/keel-bench/target/keel-bench.jar" | cut -d' ' -f1)" \
    >> "$jars/builds.txt"
  cat "$jars/builds.txt"
}

hosts() {
  echo "# $(now): hostname; CPU model; kernel; dd if=/dev/zero of=/var/lib/keel/ddtest bs=4k count=200 oflag=dsync; ping -c 5 -q to d1, d2, d3 (private)"
  for host in "$D1" "$D2" "$D3"; do
    echo
    ssh_to "$host" "hostname; grep -m 1 'model name' /proc/cpuinfo; uname -r; \
      dd if=/dev/zero of=/var/lib/keel/ddtest bs=4k count=200 oflag=dsync 2>&1 | tail -n 1; \
      rm -f /var/lib/keel/ddtest; \
      for peer in $D1 $D2 $D3; do ping -c 5 -q \$peer | tail -n 1; done" < /dev/null
  done
}

stop_all() {
  for node in "1 $D1" "2 $D2" "3 $D3"; do
    # shellcheck disable=SC2086 # split "id host"
    set -- $node
    ssh_to "$2" "systemctl kill -s KILL keel@$1 2>/dev/null; systemctl reset-failed keel@$1 2>/dev/null; true" < /dev/null
  done
}

install_build() {
  stop_all
  for host in "$D1" "$D2" "$D3"; do
    scp -q "$jars/$1.jar" "root@$host:/opt/keel/keel.jar"
    echo "$host $(ssh_to "$host" sha256sum /opt/keel/keel.jar < /dev/null | cut -d' ' -f1)"
  done
}

# A failure is recorded, never retried: the protocol forbids re-running anything.
fresh() { "$cluster" reset || echo "$(now) fresh start failed: exit $?"; }

measure() {
  measure_out=$1
  shift
  "$cluster" bench "$@" --warmup=5 --duration=30 --keys=10000 --out="$measure_out" > /dev/null \
    || echo "$(now) $measure_out exited $?"
}

block() {
  block_dir="$results/$1-$2"
  block_rep=$3
  mkdir -p "$block_dir"
  echo "$(now) block $1: $2, repetition $block_rep"
  install_build "$2" > "$block_dir/install.txt"
  fresh
  for workers in 1 16 64; do
    measure "$block_dir/put-w$workers" --mix=put:1 --workers="$workers" --seed="$block_rep"
  done
  for mode in "linear leader" "linear followers" "stale all"; do
    # shellcheck disable=SC2086 # split "linear leader" into its two words
    set -- $mode
    fresh
    "$cluster" bench --mix=put:1 --preload --workers=16 --duration=0 --keys=10000 \
      --out="$block_dir/preload-$1-$2" > /dev/null || echo "$(now) preload-$1-$2 exited $?"
    measure "$block_dir/get-$1-$2-w64" --mix=get:1 --read="$1" --read-from="$2" --workers=64 \
      --seed="$block_rep"
  done
  echo "$(now) block done"
}

run() {
  mkdir -p "$results"
  git -C "$repo" rev-parse HEAD > "$results/harness-commit"
  cp "$jars/builds.txt" "$results/builds.txt"
  block_number=0 reps_b0=0 reps_b1=0
  for build_name in $ORDER; do
    block_number=$((block_number + 1))
    if [ "$build_name" = b0 ]; then
      reps_b0=$((reps_b0 + 1))
      rep=$reps_b0
    else
      reps_b1=$((reps_b1 + 1))
      rep=$reps_b1
    fi
    block "$block_number" "$build_name" "$rep"
  done
  stop_all
  echo "$(now) all blocks done"
}

command=${1:?usage: ab.sh build | hosts | run}
case "$command" in
  build) build ;;
  hosts) hosts ;;
  run) run ;;
  *) echo "unknown command $command" >&2; exit 2 ;;
esac
