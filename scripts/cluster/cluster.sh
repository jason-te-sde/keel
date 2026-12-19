#!/bin/sh
# Drives the measurements in docs/measurements/2026-12-cluster-protocol.md.
#
# Runs as root on d3, the machine that holds node 3 and the client, from a checkout of the commit
# under test. Needs D1, D2 and D3 (private addresses) in the environment, and root SSH from d3 to
# every machine including itself.
#
#   cluster.sh deploy a|b    build the jar here, copy it everywhere, write each node's settings
#   cluster.sh reset         wipe every node and start a fresh cluster led from d1 or d2
#   cluster.sh e1 | e2 | e3 | e4    one experiment; results under results/<layout>/
#   cluster.sh e5            the re-test after the sending fix; results under results/a-retest/
#   cluster.sh bench ARGS... keel-bench run with this layout's cluster and fault commands
set -eu

: "${D1:?private address of d1}" "${D2:?private address of d2}" "${D3:?private address of d3}"
here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../.." && pwd)
state=/etc/keel/layout

ssh_to() {
  host=$1
  shift
  ssh -o BatchMode=yes -o StrictHostKeyChecking=accept-new "root@$host" "$@"
}

layout() { cat "$state"; }

# Nodes of a layout, one "id host port cpus" per line.
nodes() {
  case "$(layout)" in
    a)
      echo "1 $D1 9001 0-1"
      echo "2 $D2 9001 0-1"
      echo "3 $D3 9001 0-1"
      ;;
    b)
      echo "1 $D1 9001 0-1"
      echo "4 $D1 9004 2-3"
      echo "2 $D2 9001 0-1"
      echo "5 $D2 9005 2-3"
      echo "3 $D3 9001 0-1"
      ;;
  esac
}

cluster_spec() {
  nodes | sort -n | awk '{printf "%s%s=%s:%s", sep, $1, $2, $3; sep=","}'
}

host_of() { nodes | awk -v id="$1" '$1 == id {print $2}'; }

write_env() {
  id=$1 host=$2 cpus=$3 spec=$4
  ssh_to "$host" "cat > /etc/keel/$id.env" <<ENV
CLUSTER=$spec
CPUS=$cpus
METRICS_PORT=$((9100 + id))
ENV
}

deploy() {
  mkdir -p /etc/keel
  echo "$1" > "$state"
  (cd "$repo" && mvn -B -ntp -q package -DskipTests)
  for host in "$D1" "$D2" "$D3"; do
    scp -q "$repo/keel-node/target/keel.jar" "root@$host:/opt/keel/keel.jar"
  done
  spec=$(cluster_spec)
  nodes | while read -r id host _port cpus; do
    write_env "$id" "$host" "$cpus" "$spec"
  done
  mkdir -p "$repo/results/$1"
  git -C "$repo" rev-parse HEAD > "$repo/results/$1/commit"
  echo "deployed $(cat "$repo/results/$1/commit") as layout $1: $spec"
}

leader() {
  java -cp /opt/keel/keel.jar io.keel.node.Keelctl --cluster="$(cluster_spec)" status 2>/dev/null \
    | awk '$3 == "LEADER" {print $2}' | head -n 1
}

# Every wait has a deadline. A cluster that cannot elect within it is a result, not something to retry.
await_leader() {
  deadline=$(( $(date +%s) + 60 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    l=$(leader)
    if [ -n "$l" ]; then
      echo "$l"
      return 0
    fi
    sleep 1
  done
  echo "no leader within 60s" >&2
  return 1
}

reset() {
  nodes | while read -r id host _port _cpus; do
    ssh_to "$host" "systemctl kill -s KILL keel@$id 2>/dev/null; systemctl reset-failed keel@$id 2>/dev/null; rm -rf /var/lib/keel/$id; keel-net heal" < /dev/null || true
  done
  # Node 3 starts last: its empty log loses every pre-vote, so the client's own machine never leads.
  nodes | while read -r id host _port _cpus; do
    [ "$id" = 3 ] || ssh_to "$host" "systemctl start keel@$id" < /dev/null
  done
  l=$(await_leader)
  ssh_to "$(host_of 3)" "systemctl start keel@3"
  deadline=$(( $(date +%s) + 60 ))
  until java -cp /opt/keel/keel.jar io.keel.node.Keelctl --cluster="$(cluster_spec)" status 2>/dev/null \
      | awk '$2 == 3 && $3 == "FOLLOWER" {found=1} END {exit !found}'; do
    [ "$(date +%s)" -lt "$deadline" ] || { echo "node 3 did not join within 60s" >&2; return 1; }
    sleep 1
  done
  echo "fresh cluster, leader $l"
}

bench() {
  spec=$(cluster_spec)
  # The client gets the two cores node 3 does not use. The fault commands are templates that
  # keel-bench fills in and runs through a shell, so $p and $h are meant to stay unexpanded here.
  # shellcheck disable=SC2016
  taskset -c 2-3 java -Xms2g -Xmx4g -jar "$repo/keel-bench/target/keel-bench.jar" run \
    --cluster="$spec" \
    --kill-cmd='ssh -o BatchMode=yes root@{host} systemctl kill -s KILL keel@{id}' \
    --start-cmd='ssh -o BatchMode=yes root@{host} systemctl start keel@{id}' \
    --partition-cmd='ssh -o BatchMode=yes root@{host} keel-net cut {peers} && for p in {peers}; do ssh -o BatchMode=yes root@$p keel-net shun {host}; done' \
    --heal-cmd='for h in {host} {peers}; do ssh -o BatchMode=yes root@$h keel-net heal; done' \
    "$@"
}

out() { echo "$repo/results/$(layout)/$1"; }

e1() {
  reset
  for workers in 1 4 16 64; do
    for rep in 1 2 3; do
      bench --mix=put:1 --workers="$workers" --warmup=5 --duration=30 --keys=10000 --seed="$rep" \
        --out="$(out "e1/put-w$workers-r$rep")" > /dev/null
    done
  done
  for mode in "linear leader" "linear followers" "linear all" "stale all"; do
    # shellcheck disable=SC2086 # split "linear leader" into its two words
    set -- $mode
    reset
    bench --mix=put:1 --preload --workers=16 --duration=0 --keys=10000 --out="$(out "e1/preload-$1-$2")" > /dev/null
    for workers in 1 4 16 64; do
      for rep in 1 2 3; do
        bench --mix=get:1 --read="$1" --read-from="$2" --workers="$workers" --warmup=5 --duration=30 \
          --keys=10000 --seed="$rep" --out="$(out "e1/get-$1-$2-w$workers-r$rep")" > /dev/null
      done
    done
  done
}

e2() {
  reset
  schedule=$(out e2.schedule)
  mkdir -p "$(dirname "$schedule")"
  : > "$schedule"
  for i in $(seq 0 19); do
    at=$((10 + i * 20))
    echo "$at kill leader" >> "$schedule"
    echo "$((at + 8)) start last" >> "$schedule"
  done
  bench --mix=put:1 --workers=16 --duration=410 --keys=1000 --schedule="$schedule" --check \
    --out="$(out e2)" > /dev/null || echo "e2 exited $?" >&2
}

e3() {
  [ "$(layout)" = a ] || { echo "e3 runs on layout a" >&2; exit 2; }
  reset
  ssh_to "$D2" "cat > /etc/keel/4.env" <<ENV
CLUSTER=1=$D1:9001,3=$D3:9001,4=$D2:9004
CPUS=0-1
METRICS_PORT=9104
ENV
  schedule=$(out e3.schedule)
  mkdir -p "$(dirname "$schedule")"
  cat > "$schedule" <<SCHEDULE
20 remove 2
40 exec ssh -o BatchMode=yes root@$D2 'systemctl kill -s KILL keel@2; rm -rf /var/lib/keel/2'
41 start 4
42 add 4 $D2:9004
SCHEDULE
  bench --mix=get:5,put:4,cas:1 --workers=12 --keys=32 --value-bytes=16 --duration=90 \
    --schedule="$schedule" --check --out="$(out e3)" > /dev/null || echo "e3 exited $?" >&2
  ssh_to "$D2" "systemctl kill -s KILL keel@4; rm -rf /var/lib/keel/4 /etc/keel/4.env" || true
}

# One checked E4 history: history OUT_DIR SCHEDULE [bench args...]
history() {
  # sh has no local variables, so these names must not be ones a caller uses: e4 and e5 keep their
  # results directory in $dir, and a history that assigned $dir sent every later run to the wrong path.
  history_out=$1 history_schedule=$2
  shift 2
  reset
  bench --mix=get:5,put:4,cas:1 --workers=12 --keys=32 --value-bytes=16 --duration=120 \
    --schedule="$history_schedule" --protect=3 --check --out="$history_out" "$@" > /dev/null \
    || echo "$(basename "$history_out") exited $?" >&2
}

kills_schedule() {
  : > "$1"
  for at in 10 20 30 40 50 60 70 80 90 100 110; do
    if [ $(( at / 10 % 2 )) = 1 ]; then target=leader; else target=follower; fi
    echo "$at kill $target" >> "$1"
    echo "$((at + 5)) start last" >> "$1"
  done
}

partitions_schedule() {
  : > "$1"
  for at in 10 30 50 70 90; do
    echo "$at partition leader" >> "$1"
    echo "$((at + 8)) heal last" >> "$1"
  done
}

e4() {
  dir=$(out e4)
  mkdir -p "$dir"
  kills_schedule "$dir/kills.schedule"
  partitions_schedule "$dir/partitions.schedule"
  for seed in 1 2 3; do
    history "$dir/h1-kills-s$seed" "$dir/kills.schedule" --seed="$seed"
  done
  if [ "$(layout)" = a ]; then
    for seed in 1 2 3; do
      history "$dir/h2-partitions-s$seed" "$dir/partitions.schedule" --seed="$seed"
    done
    for seed in 1 2; do
      history "$dir/h3-stale-control-s$seed" "$dir/partitions.schedule" --seed="$seed" --read=stale
    done
  fi
}

# The re-test after the sending fix, docs/measurements/2026-12-cluster-retest-protocol.md: the
# partition histories again, one kill history and one stale control, then a short E1.
e5() {
  [ "$(layout)" = a ] || { echo "e5 runs on layout a" >&2; exit 2; }
  dir="$repo/results/a-retest"
  mkdir -p "$dir/e4" "$dir/e1"
  git -C "$repo" rev-parse HEAD > "$dir/commit"
  kills_schedule "$dir/e4/kills.schedule"
  partitions_schedule "$dir/e4/partitions.schedule"
  for seed in 1 2 3; do
    history "$dir/e4/h2-partitions-s$seed" "$dir/e4/partitions.schedule" --seed="$seed"
  done
  history "$dir/e4/h1-kills-s1" "$dir/e4/kills.schedule" --seed=1
  history "$dir/e4/h3-stale-control-s1" "$dir/e4/partitions.schedule" --seed=1 --read=stale
  reset
  for workers in 1 16 64; do
    bench --mix=put:1 --workers="$workers" --warmup=5 --duration=30 --keys=10000 --seed=1 \
      --out="$dir/e1/put-w$workers-r1" > /dev/null
  done
  for mode in "linear leader" "linear followers" "stale all"; do
    # shellcheck disable=SC2086 # split "linear leader" into its two words
    set -- $mode
    reset
    bench --mix=put:1 --preload --workers=16 --duration=0 --keys=10000 --out="$dir/e1/preload-$1-$2" > /dev/null
    for workers in 1 16 64; do
      bench --mix=get:1 --read="$1" --read-from="$2" --workers="$workers" --warmup=5 --duration=30 \
        --keys=10000 --seed=1 --out="$dir/e1/get-$1-$2-w$workers-r1" > /dev/null
    done
  done
}

command=${1:?usage: cluster.sh deploy a|b | reset | e1 | e2 | e3 | e4 | e5 | bench ARGS...}
shift
case "$command" in
  deploy) deploy "${1:?layout a or b}" ;;
  reset) reset ;;
  e1|e2|e3|e4|e5) "$command" ;;
  bench) bench "$@" ;;
  *) echo "unknown command $command" >&2; exit 2 ;;
esac
