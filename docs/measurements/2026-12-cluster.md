# Results: a real multi-machine cluster (December 2026)

Measured on 13 December 2026 at commit `35ca1c2`, following [the protocol](2026-12-cluster-protocol.md),
which was committed before the first measurement. Issue #83. Partitions were re-tested after a fix
on 19 December 2026 at commit `289a168` ([below](#re-test-after-the-fix)), and the fix's read gain
was measured as an A/B on one set of machines on 20 December 2026
([below](#same-hardware-ab-of-the-sending-fix)). Everything `keel-bench` wrote is in
[`2026-12-cluster/`](2026-12-cluster/), and every table below is regenerated from those files by the
command below, except the A/B's, which have [their own](#same-hardware-ab-of-the-sending-fix):

```bash
scripts/cluster/tables.py docs/measurements/2026-12-cluster/a docs/measurements/2026-12-cluster/b \
    docs/measurements/2026-12-cluster/a-retest
```

## What is now measured, and what the answer was

| Gap the protocol set out to close | Status | Answer |
| --- | --- | --- |
| End-to-end throughput and latency through the client, over a real network | **measured** | one client writes at 191/s, p50 5.05 ms; writes saturate near 400/s; linearizable reads near 3,400/s; stale reads reach 18,000/s |
| Whether follower reads take read load off the leader | **measured: they do not** | linearizable reads served by followers top out *below* reads served by the leader |
| Linearizability of what real clients observed, outside the simulator | **checked under the faults listed, not proven** | 12 histories, 740,893 operations, all accepted; the stale-read negative control rejected twice |

One finding the protocol did not set out to look for: **cutting one node off with a partition stopped
the whole cluster for as long as the partition lasted**, even when that node was a follower and the
other two still formed a quorum. Killing a node did not. It is not a safety problem (every history was
linearizable), but it is an availability one, and [E4](#e4-histories-under-faults) gives the evidence.
**It has since been fixed** ([#86](https://github.com/jason-te-sde/keel/pull/86)), with the cause
confirmed by a local test ([below](#fixed-after-the-measurement)), and **re-tested on the same kind
of cluster** ([below](#re-test-after-the-fix)): with a follower cut off, throughput now holds at
0.90 to 1.12 of its level outside partitions, against 0.00 to 0.01 before, and every history is still
linearizable. The fix also doubled linearizable reads at 64 workers, and an A/B of the builds before
and after it on one set of machines confirmed the gain: 1.67 times from the leader and 2.21 times from
followers, every repetition of the fix above every repetition without it
([below](#same-hardware-ab-of-the-sending-fix)).

**Throughput and latency.** Three nodes on three `c-4` machines in one region, over the private
network. One closed-loop client writes 191 puts/s at p50 5.05 ms and p99 7.96 ms. From four workers on,
writes stop getting faster (about 400/s) and latency becomes queueing. A linearizable read from one
worker takes 0.90 ms at p50 on the leader and saturates near 3,400/s; a stale read takes 0.29 ms and
reaches 18,000/s at 64 workers.

**Follower reads.** Linearizable reads served by followers reached 2,829/s at 64 workers against
3,339/s served by the leader, and spreading reads over all three nodes gave 2,634/s. With five nodes on
three machines every linearizable mode fell to about 1,400–1,600/s. The code explains why the serving
node does not matter: every linearizable read, wherever it is served, starts its own heartbeat round on
the leader (`RaftNode.beginRead`), so the leader's sending sets the ceiling, and a follower read adds a
forwarding hop and a reply. Only stale reads, which are not linearizable, scale with the nodes serving
them. After the partition fix took Raft messages off the node's small sender pool, both linearizable
modes doubled at 64 workers (6,848/s from the leader, 5,914/s from followers), and followers still
stayed below the leader ([re-test](#re-test-after-the-fix)). The README said follower reads make
reads "scale with the cluster"; this change corrects that sentence.

**Linearizability.** Twelve histories recorded by real clients over a real network were accepted by
`keel-testkit`'s checker: 740,893 operations under 106 process kills (40 leader kills in E2, 66 kills
of leaders and followers in H1), 15 partitions and one membership change. The negative control, partitions with stale reads, was rejected
both times, so the checker was able to see a violation in these histories when there was one. **This is
not Jepsen**: the fault schedules were fixed in advance, and [what was not injected](#what-this-did-not-check)
is listed below. It is evidence about these faults, on this hardware, for these durations.

## Machines and cost

| | |
| --- | --- |
| Machines | 3 × DigitalOcean `c-4`: 4 dedicated vCPU (Intel Xeon Platinum 8168, 2.7 GHz), 8 GB, local SSD |
| Region and network | `sfo2`, private network, round trip 0.7–0.8 ms |
| Disk | a 4 KiB `O_DSYNC` write (`dd`) takes 1.4–2.0 ms |
| Software | Ubuntu 24.04.5, kernel 6.8, OpenJDK 21.0.13.1, `keeld` and `keel-bench` built from `35ca1c2` on the client machine |
| Pinning | each node on two cores, the client on the other two cores of d3 |
| Time and cost | created 09:38 UTC, deleted 11:53 UTC, about 2 h 15 min; about $0.85 |

The deletion was confirmed from the account's machine list. Raw histories of the E1 runs (1.5 GB) are
not in the repository; their per-run percentiles are in each run's `kinds.tsv`.

## Deviations from the protocol

Stated before the results, because each one changes what a number means.

1. **E3 removed the leader, not a follower.** The protocol said node 2 would be a follower "by the
   start procedure", but that procedure only keeps node 3 from leading, and node 2 led term 1. E3
   therefore measured a leader removing itself and the election that follows, which is a harder case
   than the one planned. It is reported as measured.
2. **In H2 and H3, most partitions cut off a follower.** Node 3 is never partitioned (it shares d3
   with the client). After the first one or two leader partitions, node 3 won an election and kept the
   leadership, so the schedule's later "partition the leader" steps fell back to a follower, as the
   protocol specified and the event log records. In H2, **4 of the 15 partitions cut off the leader**
   (2, 1 and 1 per history), and each of those deposed it. A deposed leader still being asked for reads
   is the case ReadIndex exists for, and it happened 4 times, not 15.
3. **Every kill command exited 1.** `systemctl kill -s KILL` printed "Failed to send signal SIGKILL to
   auxiliary processes: Invalid argument" each time. The node journals show `status=9/KILL` for every
   kill, and every leader kill was followed by an election, so the processes did die; the exit code is
   kept in `events.tsv` as it was.
4. **A smoke run before the measurement was rejected by the checker, and the harness was at fault.**
   It was started by hand, without the reset that `cluster.sh` performs before every experiment, so
   the store still held values from an earlier smoke run. The checker starts every key absent, so an
   old value read back looked like a value nobody wrote; after a reset the same run was accepted.
   Every measured run went through `cluster.sh` and started from a reset. After the measurement,
   `keel-bench run --check` was changed to refuse to start against a store that holds keys (`5ea95bd`).
5. **The client machine needed Maven 3.9** (Ubuntu ships 3.8.7, which the build's enforcer rejects).
   `setup-host.sh` now installs it (`7f09fa7`). This does not affect any number.

## E1: throughput and latency

30 s measured after 5 s of warm-up, three repetitions, median shown with the range of the three
throughputs. Latency includes the client's own retries. `failed` counts operations that returned an
error, of which there were none.

**Layout A, three nodes**

| mode | workers | n | ops/s | p50 ms | p95 ms | p99 ms | max ms | failed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| get-linear-all | 1 | 3 | 616 (606–660) | 1.54 | 2.07 | 2.65 | 25.9 | 0 |
| get-linear-all | 4 | 3 | 2,219 (2,181–2,225) | 1.86 | 2.50 | 3.01 | 23.1 | 0 |
| get-linear-all | 16 | 3 | 2,636 (2,614–2,641) | 6.87 | 8.40 | 9.93 | 33.4 | 0 |
| get-linear-all | 64 | 3 | 2,634 (2,631–2,679) | 29.85 | 33.59 | 35.49 | 62.7 | 0 |
| get-linear-followers | 1 | 3 | 719 (691–725) | 1.32 | 1.87 | 2.36 | 15.9 | 0 |
| get-linear-followers | 4 | 3 | 2,227 (2,219–2,258) | 1.73 | 2.26 | 2.99 | 26.1 | 0 |
| get-linear-followers | 16 | 3 | 2,775 (2,718–2,835) | 5.67 | 6.80 | 7.81 | 33.6 | 0 |
| get-linear-followers | 64 | 3 | 2,829 (2,752–2,833) | 22.45 | 25.21 | 27.99 | 50.7 | 0 |
| get-linear-leader | 1 | 3 | 1,062 (1,051–1,067) | 0.90 | 1.21 | 1.59 | 20.3 | 0 |
| get-linear-leader | 4 | 3 | 2,985 (2,944–3,000) | 1.28 | 1.77 | 2.21 | 26.8 | 0 |
| get-linear-leader | 16 | 3 | 3,482 (3,232–3,490) | 4.52 | 5.27 | 6.45 | 37.3 | 0 |
| get-linear-leader | 64 | 3 | 3,339 (3,324–3,407) | 18.93 | 20.74 | 22.50 | 67.6 | 0 |
| get-stale-all | 1 | 3 | 3,276 (2,953–3,345) | 0.29 | 0.40 | 0.50 | 27.4 | 0 |
| get-stale-all | 4 | 3 | 10,730 (10,431–11,010) | 0.35 | 0.59 | 0.82 | 54.1 | 0 |
| get-stale-all | 16 | 3 | 15,524 (14,937–15,700) | 0.89 | 2.26 | 3.51 | 72.8 | 0 |
| get-stale-all | 64 | 3 | 17,958 (16,370–18,149) | 2.99 | 7.42 | 11.71 | 103.7 | 0 |
| put | 1 | 3 | 191 (179–192) | 5.05 | 6.21 | 7.96 | 33.3 | 0 |
| put | 4 | 3 | 405 (387–407) | 9.52 | 11.63 | 15.26 | 69.6 | 0 |
| put | 16 | 3 | 413 (402–413) | 38.12 | 42.17 | 58.27 | 104.9 | 0 |
| put | 64 | 3 | 394 (383–417) | 152.62 | 176.37 | 209.50 | 247.8 | 0 |

**Layout B, five nodes on three machines**

| mode | workers | n | ops/s | p50 ms | p95 ms | p99 ms | max ms | failed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| get-linear-all | 1 | 3 | 535 (367–552) | 1.80 | 2.26 | 2.67 | 25.3 | 0 |
| get-linear-all | 4 | 3 | 1,423 (1,422–1,426) | 2.87 | 4.16 | 5.00 | 19.4 | 0 |
| get-linear-all | 16 | 3 | 1,490 (1,467–1,497) | 11.95 | 14.31 | 16.13 | 35.5 | 0 |
| get-linear-all | 64 | 3 | 1,472 (1,461–1,480) | 49.94 | 55.97 | 60.02 | 84.4 | 0 |
| get-linear-followers | 1 | 3 | 613 (576–617) | 1.59 | 1.89 | 2.41 | 21.5 | 0 |
| get-linear-followers | 4 | 3 | 1,368 (1,367–1,373) | 2.87 | 3.69 | 4.37 | 21.9 | 0 |
| get-linear-followers | 16 | 3 | 1,419 (1,395–1,422) | 11.23 | 12.45 | 13.66 | 31.9 | 0 |
| get-linear-followers | 64 | 3 | 1,388 (1,383–1,389) | 45.90 | 48.47 | 52.27 | 80.1 | 0 |
| get-linear-leader | 1 | 3 | 913 (869–918) | 1.06 | 1.34 | 1.71 | 17.2 | 0 |
| get-linear-leader | 4 | 3 | 1,597 (1,579–1,610) | 2.45 | 3.20 | 3.83 | 20.1 | 0 |
| get-linear-leader | 16 | 3 | 1,601 (1,600–1,602) | 9.91 | 10.92 | 11.95 | 33.9 | 0 |
| get-linear-leader | 64 | 3 | 1,569 (1,552–1,570) | 40.69 | 42.78 | 45.39 | 64.1 | 0 |
| get-stale-all | 1 | 3 | 2,983 (2,932–3,291) | 0.31 | 0.49 | 0.59 | 21.6 | 0 |
| get-stale-all | 4 | 3 | 10,062 (9,744–10,907) | 0.36 | 0.64 | 0.93 | 45.7 | 0 |
| get-stale-all | 16 | 3 | 15,869 (14,016–16,381) | 0.85 | 2.09 | 3.41 | 80.5 | 0 |
| get-stale-all | 64 | 3 | 18,734 (16,883–19,285) | 2.85 | 6.36 | 10.49 | 108.7 | 0 |
| put | 1 | 3 | 168 (155–169) | 5.77 | 7.01 | 9.49 | 44.5 | 0 |
| put | 4 | 3 | 234 (233–234) | 16.57 | 19.66 | 26.96 | 74.7 | 0 |
| put | 16 | 3 | 235 (231–235) | 67.22 | 75.53 | 90.01 | 124.7 | 0 |
| put | 64 | 3 | 232 (231–234) | 272.36 | 302.13 | 324.93 | 341.8 | 0 |

**Writes.** One worker's 5.05 ms holds a round trip from the client to the leader, a durable write on
the leader, a round trip to a follower and a durable write there: at 0.7–0.8 ms per round trip and
1.4–2.0 ms per durable write, 4.2 to 5.6 ms. Throughput stops at 4 workers, and above
that latency is queueing: at 64 workers, 64 / 394 per second is 162 ms, against a measured p50 of
153 ms. The code explains the ceiling: `KeelNode.submit` proposes a command and drains the resulting
`Ready` immediately, and every drain that wrote something calls `fsync`, so each write costs its own
`fsync` on the leader and another on each follower that receives it. The README credits batching a
whole `Ready` into one `fsync` with a 60x gain on the laptop; under this workload a `Ready` rarely holds
more than one entry, so that gain is not being collected. About 400 writes/s is 2.5 ms of the leader's
single raft thread per write, between one and two `fsync`s at 1.4–2.0 ms each, which is the range
per-proposal draining predicts. The nodes were not profiled, so this is the explanation the
code and the numbers agree on, not a measured breakdown. Five nodes on three machines write at 235/s:
two nodes share each disk on d1 and d2, and a write needs three of five.

**Linearizable reads.** The leader-only mode has the lowest latency and the highest ceiling. Reads
through followers are slower by the forwarding hop and saturate lower. The ceiling matches how the node
sends: `KeelNode.dispatch` sends every Raft message as a blocking gRPC call on a pool of **four sender
threads shared by all peers**, and each linearizable read costs the leader one heartbeat per peer (plus
the reply to the follower, for a follower read). Four threads at about 0.6 ms per call allow about
3,400 rounds/s with two peers and half that with four, which is what layouts A and B measured. That is
arithmetic on the code, not a profile. The same pool was behind the partition stall below, and the
fix took Raft messages off it, so this describes the commit measured here. After the fix, the same
reads at 64 workers doubled ([re-test](#re-test-after-the-fix)), which supports this explanation.
Reads by node, in the followers mode at 16 workers in layout A,
show that the client's own machine gives no advantage: node 1 (remote) p50 5.53 ms, node 3 (local)
5.54 ms.

**Stale reads** are served from the node's own state without asking anyone, which is why they scale,
and why they are not linearizable (H3 below shows that on this cluster).

## E2: leader failover

16 writers, kill -9 of the current leader every 20 s, restart 8 s later, 20 kills per layout. Each
interval runs from the moment the kill was **issued**; the kill command (SSH to the machine, then
`systemctl`) is shown separately, because the process died somewhere inside it.

**Layout A, three nodes, 20 leader kills**

| | min | p50 | p90 | max |
| --- | ---: | ---: | ---: | ---: |
| kill command ms | 407.2 | 822.2 | 1280.3 | 1327.0 |
| election ms | 948.9 | 1461.5 | 2782.2 | 3548.5 |
| first write ms | 1571.9 | 2262.7 | 3498.2 | 4413.4 |
| write gap ms | 1525.0 | 2213.0 | 3446.4 | 4359.4 |

**Layout B, five nodes on three machines, 20 leader kills**

| | min | p50 | p90 | max |
| --- | ---: | ---: | ---: | ---: |
| kill command ms | 413.6 | 771.5 | 1275.4 | 1303.4 |
| election ms | 929.9 | 1314.6 | 1806.2 | 1878.3 |
| first write ms | 1424.5 | 1875.4 | 2435.6 | 2929.3 |
| write gap ms | 1341.2 | 1806.1 | 2395.3 | 2833.3 |

Subtracting each trial's kill-command time gives how long after the command returned another node was
seen leading: p50 578 ms and max 2.86 s in layout A, p50 507 ms and max 958 ms in layout B. The election
timeout is 500 ms to 1 s, so the typical case is one timeout. Five of layout A's twenty took 1.2 to
2.9 s, two or more timeouts; split votes are the usual cause, but the poller records leaders, not votes,
so the data does not show it. Both histories were accepted by the checker: 133,773 operations in A and
87,391 in B, with no write of unknown outcome.

## E3: a membership change under load

Layout A, the E4 workload for 90 s, no other faults. Times are from the run's first event.

| Step | At | Took |
| --- | ---: | ---: |
| remove node 2 (it was the leader, see deviation 1) | 21.09 s | 125 ms to acknowledge |
| node 3 seen leading term 2 | 21.71 s | 0.62 s after the remove was issued |
| kill node 2 and wipe its data | 41.09 s | 889 ms |
| start node 4 on d2, port 9004 | 42.09 s | 489 ms |
| add node 4 | 43.09 s | 105 ms to acknowledge |
| node 4 applied the leader's commit index as of the add (12,126) | 45.91 s | 2.72 s after the add returned |

Acknowledged operations per second over the run had a median of 664. Throughput fell to 77 and 46 in
the two seconds of the leader's removal and election, and to 259 and 370 while node 4 caught up; no
second was zero. 81 reads failed, which is what the protocol predicted for workers whose reads are bound
to node 2 once it leaves (the output counts failed reads but does not break them down by node). The
history of 55,792 operations was accepted.

## E4: histories under faults

12 workers, 32 keys, `get:5,put:4,cas:1`, linearizable reads from all nodes, 120 s per history.

| Run | Layout | Faults | Operations checked | Unknown writes | Verdict |
| --- | --- | --- | ---: | ---: | --- |
| H1 s1 | A | kill -9 every 10 s | 58,952 | 0 | LINEARIZABLE |
| H1 s2 | A | kill -9 every 10 s | 60,966 | 0 | LINEARIZABLE |
| H1 s3 | A | kill -9 every 10 s | 58,220 | 0 | LINEARIZABLE |
| H2 s1 | A | partition every 20 s | 50,813 | 0 | LINEARIZABLE |
| H2 s2 | A | partition every 20 s | 52,115 | 0 | LINEARIZABLE |
| H2 s3 | A | partition every 20 s | 50,793 | 0 | LINEARIZABLE |
| H3 s1 | A | as H2, stale reads (control) | 58,631 | 0 | NOT_LINEARIZABLE |
| H3 s2 | A | as H2, stale reads (control) | 56,346 | 12 | NOT_LINEARIZABLE |
| H1 s1 | B | kill -9 every 10 s | 41,944 | 0 | LINEARIZABLE |
| H1 s2 | B | kill -9 every 10 s | 45,240 | 0 | LINEARIZABLE |
| H1 s3 | B | kill -9 every 10 s | 44,894 | 0 | LINEARIZABLE |

H1 and H2 were required to be linearizable and were. H3, the negative control, was required to be
rejected and was, both times, with a counterexample on a single key (`k11` and `k30`).

78–86 reads failed per H1 history and 20–22 per H2 history. A failed read is not part of the history,
since it returned nothing.

### A partition of one follower stops the cluster

Acknowledged operations per second in `h2-partitions-s1`, from its `summary.txt`. Partitions were
applied at 10, 30, 50, 70 and 90 s and healed 8 s later; the first two cut off the leader, the last
three a follower.

```
  0- 19:  194  302  403  430  518  503  473  515  551  507  428    0    0   15   13    6    4    4  116  574
 20- 39:  611  624  618  573  680  682  711  711  688  717  506    0    1   14   10    7    6    3    4  542
 40- 59:  610  629  676  632  642  674  733  674  719  580  690  720  216    7    3    5    1    2    7  458
 60- 79:  508  567  494  546  648  423  677  678  633  696  490   11    7    6    2    3    2    0    0  631
 80- 99:  703  690  687  699  711  675  723  645  683  719  694  690  258    3    4    2    2    0    0  388
100-119:  528  527  670  404  701  712  694  669  600  624  645  725  635  653  651  698  672  704  716  633
```

The cluster served almost nothing for the whole of every partition, whether the node cut off was the
leader or a follower, and recovered the second the partition healed. All three H2 histories show this shape
at every partition, and both H3 histories at every follower partition: 19 follower partitions in all. With a follower cut off, the leader and the
other follower are a quorum, so writes should have continued at full speed; in a leader partition, a new
leader was seen within 1.3–1.6 s and still served almost nothing until the heal. Kills behaved
differently: in H1, throughput dipped for a second or two after each kill and recovered while the node
was still down.

The difference between the two faults points at how the node sends. A killed process refuses
connections, so a send to it fails at once. A partitioned one drops packets, so a send to it waits for
its deadline. `KeelNode.dispatch` sends every Raft message as a blocking gRPC call with a 200 ms
deadline, on a pool of four threads shared by all peers, in arrival order. While one peer is silently
unreachable, every message to it holds a sender thread for 200 ms, and the messages to the healthy
peer queue behind them, so the leader's appends to the only follower that could complete a quorum
barely leave. That is the explanation the code and the timeline agree on; it was not reproduced in
isolation after the machines were deleted, and confirming it is the first step of the fix (per-peer
sending that cannot block another peer).

### Fixed after the measurement

Issue [#85](https://github.com/jason-te-sde/keel/issues/85), fixed in
[#86](https://github.com/jason-te-sde/keel/pull/86). Nothing in the tables above was produced by the
fixed code. The fix was confirmed first by the local test below, then on the cluster
([re-test](#re-test-after-the-fix)).

**The cause, confirmed.** `PartitionIntegrationTest` runs three nodes on one machine whose links to
each other all go through a TCP relay that can be paused. A paused relay behaves like the firewall
rule used here: nothing is refused, and bytes are held until the heal. With one follower's links
paused, the test reproduced the stall. During it, all four of the leader's sender threads were blocked
in `ClientCalls.blockingUnaryCall`, called from `KeelNode.dispatch`; in the healthy window just before,
all four were idle in `LinkedBlockingQueue.take`. So the explanation above was right: the silent peer
held every thread, and the healthy follower's appends queued behind it.

**The fix.** Raft messages are now sent through gRPC's asynchronous stub. A silent peer costs a
pending call until its deadline, not a thread, so no peer can delay another peer's messages.
Failures are still counted and dropped, which Raft tolerates. The thread pool is left for streaming
snapshots, which already ran off the raft thread.

**The test, before and after**, acknowledged writes from one client in two seconds:

| Case | Before the fix | After the fix |
| --- | --- | --- |
| a follower cut off | 133 healthy, then **4** cut off | about 130 healthy, then about **196** cut off (three runs: 199, 195, 196) |
| the leader cut off, counted from four seconds after a new leader is seen | 127 healthy, then **12** cut off | passes the same threshold |

Both cases failed against the previous code and pass with the fix. They assert that throughput with a
node cut off stays at least a quarter of the healthy figure. With a follower cut off, writes go up,
because the leader has one fewer follower to send to. These are numbers from one laptop with the
test's 20 ms tick, not cluster numbers.

A [re-test protocol](2026-12-cluster-retest-protocol.md) was written and committed with the fix,
before the re-test below.

## Re-test after the fix

Run on 19 December 2026 at commit `289a168` (the fix, #86, and its documentation), following the
[re-test protocol](2026-12-cluster-retest-protocol.md). Everything `keel-bench` wrote is in
[`2026-12-cluster/a-retest/`](2026-12-cluster/a-retest/), and the tables come from the
`tables.py` command at the top of this page.

**Against the protocol's criteria:**

| Criterion, fixed before the run | Result |
| --- | --- |
| Partition and kill histories linearizable, stale control rejected | **met**: 4 of 4 linearizable, the control rejected |
| Every follower partition at ≥ 0.5 of the median outside partitions | **met**: 11 of 11, at 0.90 to 1.12 (first run: 0.00 to 0.01) |
| Every leader partition's last 3 s at ≥ 0.5 of that median | **met**: 4 of 4, at 0.79 to 0.99 |
| Linearizable reads at 64 workers up ≥ 25%, if the pool explanation was right | **met**: up 105% from the leader, 109% from followers |
| Writes within 15% of the first run's medians | **met at 16 and 64 workers** (−5%, +7%); **missed at 1 worker** (+48%) |

**Machines.** Three new `c-4` in `sfo2`, set up and run exactly as layout A, but not the same
machines and not identical ones ([readings](2026-12-cluster/logs/retest-hosts.txt)). d2 and d3 had
the first run's CPU (Xeon Platinum 8168). d1, which held node 1 and led every E1 run, had a Xeon
Platinum 8280 and a much faster disk: a 4 KiB `O_DSYNC` write took 0.34 ms there against 1.9 to
2.4 ms on d2 and d3, and 1.4 to 2.0 ms on all three machines in the first run. Average private
round trips were 0.6 to 0.9 ms. Created 03:53 UTC, deleted 06:04 UTC, about $0.81; about $0.65 of
that was the machines idling after the run ended at 04:19 UTC, before they were deleted.

**Deviation.** `cluster.sh e5` ran the first partition history and the whole short E1 correctly, but
the other four histories exited at once: `history()` assigned the variable `dir`, which `e5` also
uses, so each later history looked for its schedule under the previous run's directory
([log](2026-12-cluster/logs/retest-e5.log)). Those four were run straight afterwards on the same
cluster, with the same commands and the intended paths ([script](2026-12-cluster/logs/retest-pass2.sh),
[log](2026-12-cluster/logs/retest-pass2.log)). Every run in the protocol therefore exists once, but
four histories ran after E1 instead of before it. Every run starts from a wiped cluster, so the order
should not matter. `history()` is fixed in the same change as these results.

### Safety

12 workers, 32 keys, `get:5,put:4,cas:1`, linearizable reads from all nodes, 120 s per history, the
first run's schedules and seeds.

| Run | Faults | Operations checked | Unknown writes | Verdict |
| --- | --- | ---: | ---: | --- |
| H2 s1 | partition every 20 s | 75,673 | 0 | LINEARIZABLE |
| H2 s2 | partition every 20 s | 74,597 | 0 | LINEARIZABLE |
| H2 s3 | partition every 20 s | 74,451 | 0 | LINEARIZABLE |
| H1 s1 | kill -9 every 10 s | 62,105 | 0 | LINEARIZABLE |
| H3 s1 | as H2, stale reads (control) | 76,030 | 0 | NOT_LINEARIZABLE |

The control was rejected with a counterexample on key `k11`. Each partition history checked 43% to
49% more operations than the same seed in the first run, in the same 120 s, because the cluster kept
serving through its partitions.

### Partitions

Acknowledged operations per second while each partition held, with the definitions in `tables.py`
that the protocol fixed: "while it held" is every whole second after the partition command returned
and before the heal; "outside" is every second after warm-up that no partition touches.

| run | cut off | seconds | median while cut off | last 3 s | median outside | ratio |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| e4/h2-partitions-s1 | node 1 (leader) | 6 | 532 | 567 | 715 | 0.74 |
| e4/h2-partitions-s1 | node 2 (follower) | 6 | 693 | 655 | 715 | 0.97 |
| e4/h2-partitions-s1 | node 1 (follower) | 5 | 659 | 648 | 715 | 0.92 |
| e4/h2-partitions-s1 | node 1 (follower) | 6 | 672 | 692 | 715 | 0.94 |
| e4/h2-partitions-s1 | node 1 (follower) | 6 | 705 | 712 | 715 | 0.99 |
| e4/h2-partitions-s2 | node 2 (leader) | 6 | 562 | 629 | 720 | 0.78 |
| e4/h2-partitions-s2 | node 2 (follower) | 6 | 714 | 715 | 720 | 0.99 |
| e4/h2-partitions-s2 | node 1 (follower) | 5 | 668 | 704 | 720 | 0.93 |
| e4/h2-partitions-s2 | node 2 (follower) | 5 | 752 | 766 | 720 | 1.04 |
| e4/h2-partitions-s2 | node 1 (follower) | 6 | 646 | 648 | 720 | 0.90 |
| e4/h2-partitions-s3 | node 1 (leader) | 6 | 560 | 601 | 686 | 0.82 |
| e4/h2-partitions-s3 | node 2 (leader) | 6 | 633 | 676 | 686 | 0.92 |
| e4/h2-partitions-s3 | node 2 (follower) | 5 | 765 | 765 | 686 | 1.12 |
| e4/h2-partitions-s3 | node 2 (follower) | 6 | 763 | 771 | 686 | 1.11 |
| e4/h2-partitions-s3 | node 1 (follower) | 6 | 626 | 633 | 686 | 0.91 |

The same table for the first run, from the same command, has every ratio at 0.00 or 0.01.
`h2-partitions-s1` second by second, the same seed and schedule as the timeline
[above](#a-partition-of-one-follower-stops-the-cluster); partitions were issued at 10, 30, 50, 70
and 90 s and healed 8 s later, the first one cutting off the leader:

```
  0- 19:  261  329  418  418  467  468  488  516  531  540  442    0    6  458  504  560  567  585  513  461
 20- 39:  585  598  636  617  654  712  699  680  749  681  724  736  732  703  733  610  655  683  599  643
 40- 59:  680  711  713  646  377  631  648  755  769  780  783   17  440  686  738  648  659  631  646  683
 60- 79:  510  734  729  684  715  729  740  792  759  790  443    0  425  673  670  699  654  692  694  662
 80- 99:  701  714  697  626  625  647  764  728  756  725  460  426  713  698  681  715  694  712  629  661
100-119:  715  741  712  822  778  758  801  760  724  691  726  724  705  666  691  791  775  795  779  739
```

A leader partition now costs about two seconds while a new leader is elected and the clients find
it. A follower partition usually costs nothing. **One thing the criteria do not see:** while a
partition was being applied (`keel-net` takes 1.5 to 2.6 s to cut both directions), throughput fell
to 0 to 17 operations for about a second in 5 of the 6 partitions that cut off node 1 as a follower,
and in none of the 5 that cut off node 2 (at 51 and 71 s above). The protocol's window starts after
the command returns, so this second is not in the ratios. Its cause was not investigated. One
difference between the two followers is that node 1's disk was several times faster than node 2's.

Kills (H1) behaved as in the first run: throughput dipped for one to three seconds after a kill and
recovered while the node was still down.

### E1, one repetition

Re-test numbers with the first run's median and range over three repetitions. Node 1 led every run.

| mode | workers | re-test ops/s | first run ops/s | change | re-test p50 ms | first run p50 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| put | 1 | 282 | 191 (179–192) | +48% | 3.35 | 5.05 |
| put | 16 | 393 | 413 (402–413) | −5% | 38.87 | 38.12 |
| put | 64 | 420 | 394 (383–417) | +7% | 153.06 | 152.62 |
| get-linear-leader | 1 | 1,269 | 1,062 (1,051–1,067) | +19% | 0.76 | 0.90 |
| get-linear-leader | 16 | 5,643 | 3,482 (3,232–3,490) | +62% | 2.64 | 4.52 |
| get-linear-leader | 64 | 6,848 | 3,339 (3,324–3,407) | +105% | 8.55 | 18.93 |
| get-linear-followers | 1 | 658 | 719 (691–725) | −8% | 1.47 | 1.32 |
| get-linear-followers | 16 | 4,328 | 2,775 (2,718–2,835) | +56% | 3.49 | 5.67 |
| get-linear-followers | 64 | 5,914 | 2,829 (2,752–2,833) | +109% | 10.28 | 22.45 |
| get-stale-all | 1 | 4,901 | 3,276 (2,953–3,345) | +50% | 0.19 | 0.29 |
| get-stale-all | 16 | 14,787 | 15,524 (14,937–15,700) | −5% | 0.88 | 0.89 |
| get-stale-all | 64 | 17,572 | 17,958 (16,370–18,149) | −2% | 2.98 | 2.99 |

**Linearizable reads: the prediction held.** At 64 workers they doubled, from the leader and from
followers. Saturated stale reads and saturated writes, which do not depend on the old sender pool,
moved by 7% or less on the same machines. So the doubling comes from the change, not from the
machines (measured directly [below](#same-hardware-ab-of-the-sending-fix)), and the explanation in
[E1](#e1-throughput-and-latency) was right: the shared pool of four
sender threads set the read ceiling. Follower reads are still below leader reads, for the reason
given there: every linearizable read still costs the leader a heartbeat round.

**Writes: the prediction missed at one worker.** Saturated writes stayed near 400/s, as predicted,
since each write still costs its own `fsync`. One worker wrote 48% faster, outside the 15% the
protocol allowed. The change does not touch the write path, and single-worker numbers moved
elsewhere too: stale reads from one worker, which never send a Raft message, were 50% faster. The
likeliest cause is the machines, above all the leader's disk: one write's 3.35 ms p50 is 1.7 ms
below the first run's, close to the 1.1 to 1.7 ms that d1's faster `fsync` saves on the leader.
That is an explanation, not a measurement; the nodes were not profiled. Single-worker numbers from
this re-test should not be compared with the first run's.

## Same-hardware A/B of the sending fix

Run on 20 December 2026 following [its protocol](2026-12-cluster-ab-protocol.md), committed as
`6849269` before the machines were created. The re-test's doubling of linearizable reads came from
other machines; this run puts the builds on either side of #86 on the same three machines:
**B0** = `a9b9995` (blocking sends on four shared threads) and **B1** = `19ebd15` (#86, asynchronous
sends), in six blocks ordered B0, B1, B1, B0, B0, B1. Every run finished and nothing was re-run. The
files are in [`2026-12-cluster/ab/`](2026-12-cluster/ab/) (without the E1-style raw histories, 870 MB,
as before), and every table below is regenerated by

```bash
scripts/cluster/ab_tables.py docs/measurements/2026-12-cluster/ab
```

**Against the protocol's criteria:**

| Criterion, fixed before the run | Result |
| --- | --- |
| Linearizable reads from the leader, 64 workers: B1 at least 1.25 × B0 | **met**: 1.67, every B1 run above every B0 run |
| Linearizable reads from followers, 64 workers: B1 at least 1.25 × B0 | **met**: 2.21, every B1 run above every B0 run |
| Puts at 1, 16 and 64 workers within 15% (control) | **missed**: 1.27, 1.56 and 3.23 |
| Stale reads at 64 workers within 15% (control) | **met**: 0.94, ranges overlap |

The missed write control qualifies the read gain, as the protocol requires, and the reason is below:
on these machines B0 lost its leader and stalled for long stretches under load; B1 never lost its
leader and stalled for at most 3 seconds in a run.

**Machines.** Three new `c-4` in `sfo2`, set up as layout A
([readings before](2026-12-cluster/ab/hosts-before.txt) and [after](2026-12-cluster/ab/hosts-after.txt)).
d1 and d3 had a Xeon Platinum 8358 and a 4 KiB `O_DSYNC` write took 0.27 to 0.31 ms; d2 had a Xeon
Platinum 8168 and the same write took **10.2 to 10.9 ms**, about 35 times longer. Average private
round trips were 0.4 to 1.0 ms, except one reading of 4.4 ms from d2 to d3 after the run. Each block
installed its build's jar on all three machines and checked its SHA-256 there
([builds](2026-12-cluster/ab/builds.txt), `install.txt` in each block). The six blocks took 33 min 40 s
([log](2026-12-cluster/logs/ab-chain.log)). Created 02:13 UTC, deleted 02:56 UTC, about $0.27.

### Results

Median of three repetitions per build, range in brackets:

| workload | B0 ops/s | B1 ops/s | B1/B0 | ranges overlap | B0 p50 ms | B1 p50 ms |
| --- | ---: | ---: | ---: | --- | ---: | ---: |
| put, 1 worker | 431 (269–445) | 548 (540–601) | 1.27 | no | 1.75 | 1.57 |
| put, 16 workers | 840 (250–1,112) | 1,310 (1,224–1,491) | 1.56 | no | 10.52 | 10.12 |
| put, 64 workers | 444 (366–1,592) | 1,434 (1,424–1,470) | 3.23 | yes | 40.96 | 39.16 |
| linearizable read, leader, 64 workers | 3,962 (2,522–3,973) | 6,598 (6,556–6,737) | 1.67 | no | 15.51 | 8.67 |
| linearizable read, followers, 64 workers | 2,451 (2,295–2,918) | 5,412 (4,697–5,707) | 2.21 | no | 9.15 | 10.18 |
| stale read, all nodes, 64 workers | 26,379 (25,017–27,288) | 24,910 (24,595–28,812) | 0.94 | yes | 2.00 | 1.95 |

The leader is chosen by the election, so it was not always the same node. The script's per-run
table gives the leader of every run; where it differed between the builds:

| workload | B0, by repetition | B1, by repetition |
| --- | --- | --- |
| linearizable read, leader | 3,973 (node 3), 3,962 (node 3), 2,522 (node 1) | 6,598, 6,737, 6,556 (node 1) |
| put, 1 / 16 / 64 workers | 431 / 840 / 1,592 and 445 / 1,112 / 444 (node 1); 269 / 250 / 366 (node 1, then node 3) | 548 / 1,491 / 1,424, 601 / 1,224 / 1,470, 540 / 1,310 / 1,434 (node 1) |
| linearizable read, followers | 2,295, 2,451, 2,918 (node 1 leading) | 4,697 (node 1), 5,707 (node 2), 5,412 (node 1) |

### B0 was unstable on these machines

Added after the run, so not part of the registered report: the script also counts, for every run,
the leader changes the status poller saw and the **stalled seconds**, those of the 30 measured seconds
with under a tenth of the run's busiest second.

| build | leader changes, preloads included | measured runs with a stalled second | stalled seconds in all |
| --- | ---: | ---: | ---: |
| B0 | 3 | 10 of 18 | 91 |
| B1 | 0 | 5 of 18 | 8 |

Under B0, leadership moved from node 1 to node 3 while the keys were being written before two of the
leader-read runs, and during one single-worker put run; the put run at 64 workers in block 4 fell
below a tenth of its rate, mostly to zero, for its last 22 seconds with no leader change. B1 never lost
its leader and had at most 3 stalled seconds in any run. The follower-read runs show the same split more sharply: under B0, node 2
served **no** read in any repetition, and the reads of its 32 workers failed 64 times per run (none
failed under B1), so B0's follower numbers are node 3's alone. Under B1, node 2 served 744/s and
1,852/s in the two blocks it was a follower.

The likeliest cause is d2. Under B0 every Raft message is a blocking call on four threads shared by
all peers, and a peer that is slow to answer holds them while messages to the healthy peer wait: the
mechanism that made a partition stop the first run's cluster, here set off by a follower whose disk
took 10 ms per write. That fits every observation above, but the sender threads were not sampled, so
it is an explanation, not a measurement.

**What survives the instability.** The two B0 leader-read runs with no stall and no leader change,
served by node 3, reached 3,962/s and 3,973/s; all three B1 runs, served by node 1 on identical
hardware, reached 6,556 to 6,737/s. B1's median, 6,598/s, is **1.66 times** the mean of those two B0
runs. Node 3 shares d3 with the client, so if
anything that comparison favours B0. Those levels are also close to what the earlier runs measured on
other machines: 3,339/s for the first run's code, 6,848/s in the re-test. So on one set of machines
the read ceiling moved with the build, as the re-test inferred. Writes are another matter: the one B0
put run at 64 workers with no stall reached 1,592/s, above all three B1 runs, so the write "gains" in
the table are B0's stalls, not faster writing.

### Snapshot installs on a slow follower fail repeatedly, under both builds

Not part of the protocol, found in the nodes' logs ([journals](2026-12-cluster/ab/journals/)). In
34 minutes node 1 logged "sending a snapshot" to node 2 **123,535** times, and node 2 rejected 18,561
of them: 13,155 `failed to promote .../snapshots/<index>.snap.tmp`, 3,990 `failed to store a received
snapshot` and 1,416 `failed to sync .../<index>.snap.tmp`, while it logged storing one 10,524 times.
The rejections happened in all six blocks (1,074 to 5,637 per block) and so affect both builds; B1's
blocks logged more attempts (21,819 to 50,078 per block, against 1,631 to 12,637 under B0), since
nothing now holds a sender back. The first rejections, at 02:18:38, came from three gRPC threads
within two milliseconds, one of them naming the temporary file of the snapshot at index 8192, and
one of those threads stored that snapshot 15 ms later, which suggests concurrent installs of one
snapshot sharing a temporary file. Node 2 presumably needed snapshots because its disk fell behind
the writes (each preload alone writes 10,000 keys, past the 8,192-entry snapshot threshold). It was
not investigated further here.

```bash
gzip -dc docs/measurements/2026-12-cluster/ab/journals/keel-1.log.gz | grep -c 'sending a snapshot'
gzip -dc docs/measurements/2026-12-cluster/ab/journals/keel-2.log.gz | grep 'rejecting a snapshot' \
    | sed -E 's/.*rejecting a snapshot: //; s/[0-9]{20}-[0-9]{20}/<index>/' | sort | uniq -c
```

Diagnosed and fixed afterwards in #91. Concurrent transfers of one snapshot did share the receiver's
scratch files. The leader also treated rejections of appends sent before a snapshot as reasons to
start it again, so a follower that fell behind with a full pipeline was sent one snapshot per append
in flight. That fits the second at 02:24:47: 14,795 sends, all of the snapshot at index 49152, and no
refused snapshot logged.

## What this did not check

The protocol's list stands, and the deviations narrow it further:

- Not Jepsen. No generated schedules, no clock skew, no disk faults, no process pauses.
- Process kills and symmetric partitions of one node only, and only 4 of those partitions isolated a
  leader. No asymmetric or flapping partitions, no machine reboots, no full disk.
- One membership change, without concurrent faults.
- One region, one instance size, no TLS, 90 to 410 seconds per run.
- Five nodes ran as five processes on three machines.
- No CPU or `fsync` profile of the nodes, so the explanations of the write and read ceilings rest on
  the code and the shape of the numbers, not on a measured breakdown. The partition stall's cause was
  later confirmed by a local test, and its fix re-tested on the cluster.
- The re-test ran each history once (H2 three times) and each E1 point once, on three machines that
  were not identical to the first run's, so its single-worker E1 numbers do not compare with the
  first run's. The one-second drop while some follower partitions were being applied was not
  investigated.
- The A/B ran three repetitions per build on one set of machines, one of which had a disk about 35
  times slower than the others. Which node led was left to the election and differed between the
  builds in some runs. B0's stalls and the repeated snapshot rejections on node 2 were found in the
  numbers and the logs and were not investigated further.

## Checking a history again

```bash
gunzip -k docs/measurements/2026-12-cluster/a/e4/h2-partitions-s1/history.tsv.gz
java -jar keel-bench/target/keel-bench.jar check \
    --history=docs/measurements/2026-12-cluster/a/e4/h2-partitions-s1/history.tsv
```
