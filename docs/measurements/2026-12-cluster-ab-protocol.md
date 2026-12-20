# Protocol: the sending fix as an A/B on one set of machines (December 2026)

**Status: run on 20 December 2026.** Results are in
[`2026-12-cluster.md`](2026-12-cluster.md#same-hardware-ab-of-the-sending-fix). Every block ran in
the registered order and nothing was re-run; the leader-change and stall counts there were added
after the run. Everything below is as committed before the run.

Written and committed before any machine for it was created, like
[the first protocol](2026-12-cluster-protocol.md) and [the re-test's](2026-12-cluster-retest-protocol.md),
so the numbers cannot choose the method. Results go in [`2026-12-cluster.md`](2026-12-cluster.md), in a
section of their own, whichever way they come out.

## Why

Linearizable reads at 64 workers from the leader went from 3,339/s in the first run (13 December,
three repetitions) to 6,848/s in the re-test (19 December, one repetition), after #86 made Raft sends
asynchronous. The re-test ran on three other machines, and its d1, which held the leader, had a
faster CPU and a disk about five times faster at `O_DSYNC` writes. The re-test attributed the
doubling to the change because saturated writes and stale reads did not move, which is an inference,
not a comparison. This run measures both builds on the same three machines, interleaved, with three
repetitions each.

## The two builds

| Build | Commit | What it is |
| --- | --- | --- |
| **B0** | `a9b9995` | the first parent of #86: every Raft message a blocking gRPC call on four sender threads shared by all peers |
| **B1** | `19ebd15` | #86 itself: every Raft message an asynchronous call |

Between the two, the only change to code that ships is the sending path in `KeelNode`
(`git diff --stat a9b9995 19ebd15 -- '*/src/main/*'` lists `KeelNode.java` alone); the rest of #86 is
tests, `scripts/cluster/` and a protocol. `main` is not used as B1: later commits move RocksDB from
10.10 to 11.14 and bump slf4j-api and the protobuf plugin, which would put a storage-engine change
into the comparison.

Each build's server jar (`keel-node/target/keel.jar`) is built on d3 from its own commit. The client
is one `keel-bench.jar`, built from B1 and used for every run of both builds: `keel-bench` and
`KeelClient` have the same source in B0 and B1. The harness scripts are this branch's
`scripts/cluster/`, so both builds are driven by the same commands.

## Machines

Three new `c-4` in `sfo2`, Ubuntu 24.04, prepared with `setup-host.sh`, in layout A of the first
protocol: nodes 1 to 3 on d1 to d3, the client on d3, the same pinning, node configuration and start
procedure (node 3 starts last, so node 1 or node 2 leads). Before the first block and after the last,
`ab.sh hosts` records each machine's CPU model, kernel, a 4 KiB `O_DSYNC` write test (`dd`, the
re-test's command) and round trips to the other machines.

## One block

A block runs every workload once on one build. It starts by stopping every node, installing that
build's `keel.jar` on all three machines and recording its SHA-256 on each. Then, with the first
protocol's flags (5 s warm-up, 30 s measured, keys `k0..k9999`, 64-byte values):

| Step | Runs |
| --- | --- |
| fresh cluster | put at 1, 16 and 64 workers |
| fresh cluster, every key written once | linearizable read from the leader, 64 workers |
| fresh cluster, every key written once | linearizable read from the followers, 64 workers |
| fresh cluster, every key written once | stale read from all nodes, 64 workers |

That is the re-test's short E1 at these points, in its order. The seed is the block's repetition
number for its build (1, 2 or 3), as in the first run.

## Order

Six blocks on the same three machines, without recreating them: **B0, B1, B1, B0, B0, B1** (ABBA,
then AB), so each build runs three times and neither build always runs first or last. The blocks run
unattended, one after the other, from `scripts/cluster/ab.sh run`; they take about 35 minutes.

## What gets reported

For each of the six workloads and each build: acknowledged operations per second and p50 latency of
every repetition, their median and range, and the ratio of B1's median to B0's. The numbers are read
from each run's `kinds.tsv` by a script committed with the results. The leader of every run is
taken from its `events.tsv`; if the leader sat on different machines for the two builds, the
read and write numbers are also given by leader.

## What counts

Decided now.

1. **The read gain.** The re-test's prediction is kept: linearizable reads at 64 workers, from the
   leader and from the followers, are predicted at **at least 1.25** times B0's median under B1. A
   ratio below 1.25 for either means the re-test's doubling is reported as **not reproduced** on one
   set of machines. The gain is called **separated from the noise** only if every B1 repetition is
   faster than every B0 repetition (the ranges do not overlap).
2. **Controls.** Puts at 1, 16 and 64 workers and stale reads at 64 workers do not depend on the
   old sender pool in the first run's explanation, and are predicted within **15%** (ratio 0.85 to
   1.15). A control outside that band is reported with its numbers, and any read gain is then
   qualified by it.
3. **Everything is published.** The results section goes into `2026-12-cluster.md` whichever way the
   ratios fall, and every number in it is traceable to a file committed under
   `docs/measurements/2026-12-cluster/ab/`.

## Stopping rules

- Once the first block starts, no run is shortened, skipped or re-run. A run or a fresh start that
  fails is recorded in the log and the block goes on to its next step.
- The three machines are deleted by **05:30 UTC on 20 December 2026** whatever state the blocks are
  in. If blocks are unfinished by then, the finished ones are reported and labelled incomplete, and
  the ratios are given only for workloads that have all six repetitions.

## What this does not check

Everything the first protocol lists, and:

- One set of three machines. That removes the machine difference between B0 and B1; it says nothing
  about how either build does on other machines.
- Three repetitions per build. The ranges are the noise this run can see, not a confidence interval.
- Which node leads is left to the election, as in the first run, so it can differ between blocks.
- No CPU or `fsync` profile of the nodes, so this measures whether the gain exists on one set of
  machines, not why.

## Cost

Three `c-4` at $0.125/h each, about 1.5 hours including setup and builds, about $0.55; deleted as
soon as the results are copied off, and the deletion confirmed from the account's machine and volume
lists.
