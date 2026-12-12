# Protocol: a real multi-machine cluster (December 2026)

Written and committed before the first measurement, so the numbers cannot choose the method.
Results go in [`2026-12-cluster.md`](2026-12-cluster.md), next to this file. Issue #83.

## Why

Every number in the README comes from one laptop, and the integration tests run three nodes on
loopback. Three claims have never been measured anywhere:

| Gap | What closes it here |
| --- | --- |
| End-to-end throughput and latency through the client, over a real network | E1 |
| Whether follower reads (ReadIndex, design note 0003) take read load off the leader | E1, read modes compared at 3 and 5 nodes |
| Linearizability of what real clients observed, outside the simulator | E4, plus the histories of E2 and E3 |

E2 (leader failover) and E3 (a membership change under load) are measured because a real
deployment depends on them and the integration tests only check that they work, not how long
they take.

## Machines

Three DigitalOcean Droplets, size `c-4` (4 dedicated vCPU, 8 GB, local SSD), region `sfo2`,
Ubuntu 24.04, OpenJDK 21 headless from the distribution. All traffic between nodes and between
the client and the nodes uses the private network. The account allows at most three benchmark
machines at once, which decides the two layouts:

| Layout | d1 | d2 | d3 |
| --- | --- | --- | --- |
| **A**, three nodes | node 1 | node 2 | node 3 + client |
| **B**, five nodes | nodes 1 and 4 | nodes 2 and 5 | node 3 + client |

Every node process is pinned to two cores with `taskset`, and the client to the other two cores
of d3, so each node has the same CPU in both layouts and the client never competes with a node
for a core.

What the layouts do not give, stated up front:

- **The client shares a machine with node 3.** Its calls to node 3 never cross the network. The
  start procedure keeps node 3 from leading the steady-state runs (below), and reads served by
  node 3 are reported separately from reads served by remote nodes where the difference matters.
- **Layout B is five processes on three machines.** Two nodes share a disk and a network
  interface on d1 and on d2, so the five-node numbers include that contention. A crash of d1
  would take two voters at once; the faults injected here are process kills, which the layout
  does not affect. Results are labelled "5 nodes on 3 machines", never "5 machines".

## Node configuration

`keeld` from the commit under test, defaults except where listed:

```
--id=N --cluster=<every voter, private addresses> --data-dir=/var/lib/keel/N
--metrics-port=91NN --insecure
```

- Tick 50 ms, so heartbeats every 50 ms and election timeouts randomized in 500 ms to 1 s.
- Request timeout 5 s, snapshot threshold 8192 entries, heap state machine.
- `--insecure` is deliberate: nodes listen only on private addresses, and the measurement is of
  consensus and the client path, not of TLS. A TLS run is not part of this protocol.

**Start procedure.** Stop every node, wipe every data directory, start every node except node 3,
wait until one of them reports itself leader, then start node 3. Node 3's empty log loses every
pre-vote against a log that already holds the leader's no-op, so leadership stays on d1 or d2
until a fault moves it. E1 runs immediately after a fresh start; E2 to E4 restart from scratch.

## The harness

`keel-bench` (this repository, not published). One JVM on d3 runs every client, so every
operation's invocation and completion are read from one monotonic clock (`System.nanoTime`),
which is what makes the recorded history checkable. Each worker is closed-loop: one request
outstanding at a time, through the shipped `KeelClient`, writes with a session so retries are
exactly-once.

- Writes always go through a client that knows the whole cluster and follows leader hints.
- Reads go through a client bound to one node, chosen by `--read-from`: `leader` (the leader at
  the start of the run), `followers` (worker `i` reads from follower `i mod F`), or `all`
  (worker `i` reads from node `i mod N`).
- `--read=linear` is ReadIndex; `--read=stale` asks the node for whatever it holds.
- A status poller per node samples role, term, commit and applied index every 10 ms and records
  every change, which is where election times come from.
- Faults come from a schedule file executed in order by one thread. Each fault records when its
  command was issued and when it returned.

Latency is from just before the client call to just after it returns, so it includes the
client's own retries and backoff. Percentiles are nearest-rank over every acknowledged operation
in the measured window; nothing is sampled or averaged away.

## E1: throughput and latency

Fresh cluster, start procedure, then for each mode and each worker count `1, 4, 16, 64`:
5 s warm-up, 30 s measured, three repetitions, keys `k0..k9999`, values 64 bytes.

| Mode | Flags |
| --- | --- |
| put | `--mix=put:1` |
| linearizable read, leader | `--mix=get:1 --read=linear --read-from=leader` |
| linearizable read, followers | `--mix=get:1 --read=linear --read-from=followers` |
| linearizable read, all nodes | `--mix=get:1 --read=linear --read-from=all` |
| stale read, all nodes | `--mix=get:1 --read=stale --read-from=all` |

Keys are written once before the read modes so reads return values. Reported: acknowledged
operations per second, p50, p95, p99 and max, errors, for each repetition and the median of the
three. Follower-read scaling is read off by comparing the leader-only, followers-only and
all-node modes, and the same modes between layouts A and B.

## E2: leader failover

Fresh cluster, 16 writers (`--mix=put:1`, keys `k0..k999`), and a schedule that every 20 s kills
the current leader with `kill -9` (`systemctl kill -s KILL`) and restarts it 8 s later, leaving
12 s for it to catch up before the next kill. 20 kills per layout. For each kill, measured from the moment the kill was **issued**:

- **election**: the first status poll in which another node reports itself leader;
- **first write**: the completion of the first acknowledged put that was *invoked* after the
  kill command returned;
- **write gap**: from the last put acknowledged before the kill was issued to the first put
  acknowledged after it returned, which is the outage a client experiences.

The process died somewhere inside the kill command, so each interval is an upper bound on the
time since death, and the command's own duration (an SSH round trip on the private network) is
reported as how much it can overstate it. Measuring from the command's return instead was the
first draft; the local dry run showed why not: when the command is slow, the new leader can be
elected before it returns and the election is then missed entirely.

## E3: a membership change under load

Layout A, the mixed workload of E4 with no other faults, 90 s. At 20 s, remove node 2 (a
follower, by the start procedure); at 40 s, kill it and wipe its data directory; at 41 s, start
node 4 on the same machine at port 9004 with the remaining voters and itself in its `--cluster`;
at 42 s, `member add 4`. Reported: how long each change took to be acknowledged, how long node 4
took to reach the leader's commit index as it stood when the add returned, acknowledged
operations per second over the whole run, and the checker's verdict on the history.

Workers whose reads are bound to node 2 keep trying it after it is removed and then killed, and
each such read stalls its worker for the client's whole retry budget (12 attempts). The timeline
shows that as lost throughput; it is the shipped client's behaviour, not something to tune away.

`keeld` has no flag for joining as a non-voter: a node counts every `--cluster` entry as a
voter from its first start. Node 4 therefore campaigns until it is added, and cannot win only
because its empty log fails the up-to-date check. That is the procedure `docs/operations.md`
describes, measured as it is, not a recommendation.

## E4: histories under faults

12 workers, keys `k0..k31`, mix `get:5,put:4,cas:1`, linearizable reads from all nodes, values
unique per write. Each history runs 120 s and is checked with `Linearizability.check` and
`KvModel` from `keel-testkit`.

| History | Layout | Faults |
| --- | --- | --- |
| H1 | A and B | every 10 s, `kill -9` a node (the leader on even ticks, a random other node on odd ones), restart it 5 s later |
| H2 | A | every 20 s, cut the leader off from the other nodes with `iptables` for 8 s, then heal |
| H3 | A | as H2, but with `--read=stale`: the negative control |

Three histories of H1 per layout, three of H2 and two of H3.

**How the partition works**, because the client shares d3 with node 3 and a partition by address
alone would cut the client off as well. Nodes run as user `keel` and the client as root, and every
rule matches packets *sent by `keel` processes* (`iptables -m owner`): the cut node stops sending
to port 9001 on the other machines, and the other machines' nodes stop sending anything to it.
The cut node can still answer the client, whose ports are not 9001, and the client can still reach
everyone; SSH is not touched. A node on d3 cannot be cut this way without also silencing the
other nodes' answers to the client, so node 3 is never the one partitioned: if node 3 leads at a
partition tick, a follower is cut off instead and the event log says so.

**How a history becomes checkable:**

- A read that failed is dropped. It returned nothing, so it constrains nothing.
- A write that threw is an operation of **unknown outcome**: the checker tries it both applied
  and never applied. It is never counted as failed, because a timed-out write may have committed.
- Operations on different keys are checked independently, which `Linearizability` does by itself.

**What counts:** H1 and H2 must be linearizable. A rejection is a bug finding and is reported
with its counterexample, not retried away. H3 is expected to be rejected; if it is accepted, the
run did not produce a stale read, and the control is reported as inconclusive rather than as
evidence about the checker.

## Reproducing it

Everything above is `scripts/cluster/`. On three fresh Ubuntu 24.04 machines with root SSH between
them, from a checkout of the commit under test on d3:

```bash
scripts/cluster/setup-host.sh node      # on d1 and d2
scripts/cluster/setup-host.sh client    # on d3
export D1=<private address> D2=<private address> D3=<private address>
scripts/cluster/cluster.sh deploy a
scripts/cluster/cluster.sh e1           # then e2, e3, e4
scripts/cluster/cluster.sh deploy b
scripts/cluster/cluster.sh e1           # then e2, e4
```

Each run leaves `history.tsv`, `events.tsv`, `kinds.tsv` and `summary.txt` under
`results/<layout>/`, and `keel-bench check --history=...` rechecks any history offline.

## What this does not check

- **It is not Jepsen** and is not described as one. There is no generator of adversarial
  schedules, no clock skew, no disk faults, no process pauses, and the fault schedules are fixed
  in advance.
- Faults are process kills and symmetric partitions of one node. No asymmetric or flapping
  partitions, no message reordering beyond what TCP does, no machine reboots, no full-disk.
- Membership is changed once, without concurrent faults (issue #48 is still open).
- One region, one instance size, one JVM build, no TLS.
- The checker's own limits apply: a partition it cannot finish within its state budget is
  reported as **not checked**, never as linearizable.

## Cost and cleanup

Three `c-4` at $0.125/h each. About three hours for both layouts, about $1.15 before tax. The
machines are deleted as soon as the last history is copied off, and the deletion is confirmed
from the account's machine list.
