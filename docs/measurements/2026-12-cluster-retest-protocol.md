# Protocol: re-testing partitions after the sending fix (December 2026)

**Status: run on 19 December 2026.** Results are in
[`2026-12-cluster.md`](2026-12-cluster.md#re-test-after-the-fix), with two deviations listed there:
four of the histories were run again straight after `cluster.sh e5` because of a bug in the script,
and the three machines were not identical to the first run's. Everything below is as committed
before the run.

Written and committed before the re-test, like [the first protocol](2026-12-cluster-protocol.md),
so the numbers cannot choose what counts as fixed. Results go in
[`2026-12-cluster.md`](2026-12-cluster.md), in a section of their own.

## Why

The first run found that a partition cutting off a single node stopped the whole cluster for as
long as it lasted, a follower included, while a killed node did not. The cause was in
`KeelNode.dispatch`: every Raft message was a blocking gRPC call on four threads shared by all
peers, so a peer that drops packets held every thread until its deadline and the messages to the
healthy peer queued behind them. A local test reproduced it (writes fell from 133 to 4 in two
seconds with one follower's links paused) and the leader's four sender threads were all found
blocked in `blockingUnaryCall` during the stall. Messages are now sent asynchronously, so a silent
peer costs a pending call rather than a thread. This re-test asks whether that holds on the same
hardware, over a real network, under the same partitions.

## Machines and commit

Exactly as in the first protocol, layout A only: three `c-4` in `sfo2`, nodes 1 to 3 on d1 to d3,
the client on d3, the same pinning, node configuration and start procedure. The commit under test is
`main` after the fix is merged; `cluster.sh e5` records it in `results/a-retest/commit`.

## What runs

`scripts/cluster/cluster.sh e5`, writing under `results/a-retest/`:

| Run | Same as | Repetitions |
| --- | --- | --- |
| partitions, `h2-partitions-s1..s3` | H2 of the first protocol, the same schedule and seeds | 3 |
| kills, `h1-kills-s1` | H1, as a regression check on the changed sending path | 1 |
| stale control, `h3-stale-control-s1` | H3 | 1 |
| short E1 | E1's put, linear leader, linear followers and stale all, at 1, 16 and 64 workers | 1 each |

## What counts

Decided now, from definitions already in `scripts/cluster/tables.py` (`partition_windows`), which
were checked against the first run before the re-test: there, every partition held throughput at
0.00 to 0.01 of the median outside partitions.

1. **Safety.** Every partition and kill history must be linearizable, as before. The stale control
   must be rejected; if it is accepted, it is reported as inconclusive.
2. **The stall is gone** if every partition that cut off a **follower** keeps its median throughput,
   while cut off, at no less than **0.5** of the run's median outside partitions. A partition that
   cut off the **leader** passes if the median of its last three seconds before the heal is at least
   0.5 of that median: the old leader's clients have to time out and find the new one, so the early
   seconds are expected to be low. Any partition below its threshold means the fix is reported as
   incomplete on the cluster, with its numbers.
3. **A prediction about reads, written down so it can be wrong.** The first results explained the
   linearizable read ceiling (3,339/s from the leader at 64 workers) by the same four-thread pool.
   That pool no longer carries Raft messages, so if the explanation was right, linearizable reads at
   64 workers rise by at least **25%**. If they do not, the explanation was wrong, and the results
   say so. Writes are attributed to one `fsync` per proposal, which this change does not touch; they
   are predicted to stay within **15%** of the first run's medians.
4. The short E1 is one repetition per point, and is compared with the first run's medians and their
   range across three repetitions, which is the noise to expect.

## What this does not check

Everything the first protocol lists, and: node 3 is still never partitioned, so after the first one
or two partitions most of them cut off a follower. That is the case the fix is about.

## Cost

Three `c-4` at $0.125/h each, about one hour including setup, about $0.40; deleted as soon as the
results are copied off, and the deletion confirmed from the account's machine list.
