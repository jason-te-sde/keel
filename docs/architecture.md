# Architecture

## Layering

```
                       keelctl (CLI)          KeelClient
                            |                     |
                            +----- gRPC ----------+
                                     |
   +---------------------------------|------------------------------+
   |  keel-node                      v                             |
   |                          KvServiceImpl                         |
   |                                 |                             |
   |          +----------------------+---------------------+        |
   |          |                                            |       |
   |    raft thread  <-- RaftTransport <-- gRPC       apply thread  |
   |          |                                            |       |
   +----------|--------------------------------------------|-------+
              v                                            v
        keel-raft (RaftNode)                        keel-kv (StateMachine)
              |                                            |
              v                                     heap or RocksDB
        keel-storage (SegmentedLog)
```

Dependencies point inward. `keel-raft` depends on nothing but the schema module and a
logging facade; it does not know that `keel-storage` or gRPC exist. The core defines the
`RaftStorage` port and `keel-storage` implements it, so the disk is a detail the core
cannot reach.

## The core is a pure state machine

`RaftNode` owns no threads, reads no clock, performs no I/O, and holds no locks. Its
entire surface is:

- `tick()` — one unit of logical time has passed
- `step(RaftMessage)` — a message arrived
- `propose(byte[])`, `requestRead(long)`, `campaign()` — things a driver asks for
- `ready()` / `advance(Ready)` — collect the work, then confirm it was done

Randomness is an injected `Random`. Membership iterates in sorted order. Nothing in the
core consults the environment.

Two consequences, and they are the reason for the design:

1. **A cluster is a pure function of one seed.** The simulator can run five nodes for
   twelve hundred ticks with partitions, crashes, drops, and duplicates, and get exactly
   the same run every time. A failure reported as "seed 8123" reproduces.
2. **No synchronization is needed.** Exactly one thread ever calls in, which the node
   layer enforces structurally rather than by convention.

## Where the durability boundary is

`Ready` is a batch, and the order it documents is not advisory:

1. write the hard state, if it changed
2. write the entries
3. **sync**
4. send the messages
5. apply the committed entries
6. `advance()`

Step 3 before step 4 is the whole game. An acknowledgement is a promise that an entry
will survive a crash, and a leader counts acknowledgements toward a quorum. Sending
first turns that promise into a guess, and a majority restarting at the wrong moment
then loses an entry that was reported committed.

Applying after sending is a latency choice rather than a safety one: followers learn the
new commit index a round trip sooner.

The core cannot get this wrong on the driver's behalf, so the API is shaped to make it
hard to get wrong: one batch, one documented order, and a read-only storage view inside
the core.

## Threads in a running node

```mermaid
flowchart TB
    subgraph client["client side"]
        CTL["keelctl"]
        API["KeelClient<br/><i>leader hints, sessions</i>"]
    end

    subgraph node["keel-node · one process"]
        GRPC["gRPC services"]
        RAFTTHREAD["<b>raft thread</b><br/>owns the core, persists, sends"]
        APPLY["<b>apply thread</b><br/>state machine, client futures"]
    end

    subgraph core["keel-raft · pure state machine"]
        RN["RaftNode<br/><i>no threads · no clock · no I/O · no locks</i>"]
    end

    WAL["keel-storage<br/><i>segmented, checksummed, append-only</i>"]
    SM["keel-kv<br/><i>heap or RocksDB</i>"]

    CTL --> API
    API -- "gRPC" --> GRPC
    GRPC -- "tasks" --> RAFTTHREAD
    RAFTTHREAD -- "step / tick" --> RN
    RN -- "Ready batch" --> RAFTTHREAD
    RAFTTHREAD -- "persist then send" --> WAL
    RAFTTHREAD -- "committed entries" --> APPLY
    APPLY --> SM
```

| Thread | Owns | Never does |
| --- | --- | --- |
| `keel-raft-N` | `RaftNode`, the `LogStore` | Block on the network |
| `keel-apply-N` | applying to the state machine | Touch `RaftNode` |
| `keel-send-N` (4) | streaming snapshots to followers | Touch `RaftNode` |
| `keel-tick-N` | posting ticks to the raft thread | Anything else |
| gRPC threads | decoding requests | Touch `RaftNode` directly |

Raft messages go out on asynchronous gRPC calls with a deadline, so a peer that has gone
silent costs a pending call rather than a thread (#86). Before that change every message was a
blocking call on the four sender threads, and one partitioned follower could hold all of them.

Everything that needs the core posts a task to the raft thread. Disk writes happen on
that thread, synchronously, so a slow disk appears as latency rather than as a queue
that grows until the heap runs out.

The apply loop is separate because a state machine blocked on a disk must not stall
replication. That also means the state machine's applied index trails the core's commit
index, which is why a linearizable read waits on the *state machine's* progress and not
the core's.

The state machine is guarded by a lock, because reads arrive on gRPC threads while the
apply loop is writing. Routing reads through the apply thread would remove the lock at
the cost of latency and a queue; the lock is the trade, and the code says so.

## The path of a write

```mermaid
sequenceDiagram
    participant C as client
    participant L as leader
    participant F as followers
    participant SM as state machine

    C->>L: Put(key, value, session)
    L->>L: append entry, assign index
    L->>L: write + fsync
    L->>F: AppendEntries
    F->>F: write + fsync
    F-->>L: accepted
    Note over L: quorum reached, and the entry<br/>is from the current term (5.4.2)
    L->>SM: apply
    SM-->>C: result
```

1. `KvServiceImpl.put` builds a `Command` and calls `KeelNode.submit`.
2. On the raft thread, `RaftNode.propose` appends the entry and returns its index. The
   write is registered as pending under that index.
3. `drainReady()` writes the entry, syncs, and sends `AppendEntries` to the followers.
4. Followers persist and acknowledge. The leader advances its commit index once a quorum
   has stored an entry *from its own term* (paper 5.4.2).
5. Committed entries go onto the apply queue. The apply thread applies each one and
   completes the pending write with the state machine's result.
6. If a different command turns up at that index, the write never committed and the
   pending future fails with `OverwrittenException`. The client sees a timeout and can
   safely retry, and with a session that retry is exactly-once.

## The path of a linearizable read

1. `KeelNode.read` registers a pending read and calls `RaftNode.requestRead` on the raft
   thread.
2. If this node is not the leader, the request is forwarded to the leader. If no leader
   is known, the read fails immediately: there is nobody to ask.
3. The leader records `readIndex = commitIndex` and starts a heartbeat round carrying a
   round token. It answers only once a quorum has responded to *that* round. This is the
   step that rules out a leader that has already been replaced, and skipping it is the
   usual stale-read bug.
4. If the leader has not yet committed an entry in its current term, the read is held
   rather than answered, because the leader does not yet know its own committed prefix.
   The no-op appended on election is what resolves this.
5. The answer is a `ReadState`, which carries an index and not a value. The read waits
   for the state machine to reach that index, then reads local state.

A follower serving its own read is still linearizable, because the index came from a
leader that confirmed itself. It does not take load off the leader: the leader still runs
one heartbeat round per read, wherever the read is served, and on a real cluster
linearizable reads through followers topped out below reads served by the leader
([measured](measurements/2026-12-cluster.md)). Nothing is appended to the log for a read.

## Snapshots

The state machine is serialized, the log prefix discarded, and a follower that has
fallen past the leader's oldest retained entry caught up from the snapshot instead.

The core's part is narrow: it decides *when* a follower needs a snapshot and *which
boundary* it establishes. It never moves bytes, because it has no I/O. So
`RaftMessage.InstallSnapshot` carries metadata only, and the transport streams the
payload on its own RPC whose **response means installed, not received**. A leader must
not learn a follower holds a snapshot before the follower holds it.

Three orderings carry the safety here, and each can lose committed data if reversed:

1. The state machine snapshot is written and fsynced **before** the log is compacted.
   Compaction is the point of no return.
2. A received snapshot is durable and checksum-verified **before** the core is told.
3. A snapshot in a `Ready` batch is installed **before** that batch's entries are
   appended, because those entries sit above its boundary.

Startup refuses to run if the log claims a boundary that no snapshot covers. The
entries below it are gone and so is their effect; continuing would hide data loss.

## Membership changes

One voter at a time. With a single change in flight the old and new majorities always
overlap, so no joint configuration is needed.

Four rules:

- A change takes effect when the entry is **applied**, not when it is appended.
  Applying early would mean counting a vote from a node that is not a member yet.
- A leader will not append a second change while the first is unapplied. Two in flight
  can produce two disjoint majorities, and therefore two leaders in one term.
- A leader removed from the configuration steps down. It cannot lead a cluster it is
  not in, because it cannot count its own vote toward anything.
- Membership travels in snapshots, because a node restoring from one cannot recover the
  configuration from the log: the entries that carried it are what the snapshot
  replaced.

A joining node starts as a **non-voter**: it accepts entries, does not campaign, and is
not counted in any quorum until the entry adding it is applied. That is why the node
layer keeps the address book and the voter set separate — a joining node knows where
everyone is and is a member of nothing. Addresses travel inside the configuration
entries, so membership comes from the log and nowhere else.

## What is deliberately not here

- **No joint consensus**, ever. Single-node changes make it unnecessary; see
  `docs/design/0004-scope.md`.
- **No leader leases.** They would let a leader skip the ReadIndex quorum round for a
  bounded window, at the cost of a clock assumption the core does not currently make.
- **No learners**, no leader transfer, no multi-raft.

## What is implemented

| | Paper | Notes |
| --- | :---: | --- |
| Leader election, randomized timeouts | 5.2 | |
| Log replication, conflict-index backtracking | 5.3 | Converges in a round trip per term, not per index |
| Election restriction | 5.4.1 | |
| Commit rule for earlier-term entries | 5.4.2 | The figure 8 case, with a test that holds it still |
| Log compaction and snapshots | 7 | Streamed; the response means installed, not received |
| Single-node membership changes | 4.3 | One at a time, so majorities always overlap |
| Pre-vote | 9.6 | Plus a test that shows the term running away without it |
| Check-quorum | 6.2 | |
| Linearizable reads via ReadIndex | 6.4 | On leaders and followers |
| Exactly-once client sessions | 6.3 | Part of the state machine, so snapshots carry them |
| Crash-recoverable write-ahead log | | Checksummed, append-only, torn tails survivable |

The parts that are about being run rather than about consensus:

| | Notes |
| --- | --- |
| Mutual TLS between nodes | the cluster CA is the membership boundary: a foreign certificate fails the handshake |
| Token-authenticated clients | with a separate admin token, because ejecting a node is not the same privilege as writing a value |
| Secure by default | a node refuses to bind a non-loopback address without TLS and a token, unless `--insecure` |
| Prometheus metrics | plus `/healthz` and `/readyz`, which answer different questions |
| Container image | built and exercised by CI, not just committed |
| Config file | properties, with flags overriding |
| Streamed snapshots | one chunk in memory on each side, so a state machine may exceed the heap |

## Reading the code

In this order:

| File | Why |
| --- | --- |
| [`raft/RaftNode.java`](../keel-raft/src/main/java/io/keel/raft/RaftNode.java) | the state machine, with paper sections cited where an argument is relied on |
| [`raft/Ready.java`](../keel-raft/src/main/java/io/keel/raft/Ready.java) | the contract that makes persist-before-send structural |
| [`testkit/Invariants.java`](../keel-testkit/src/main/java/io/keel/testkit/Invariants.java) | the paper's safety properties as executable checks |
| [`testkit/linz/Linearizability.java`](../keel-testkit/src/main/java/io/keel/testkit/linz/Linearizability.java) | Wing and Gong search, decomposed per key and memoized |
| [`storage/SegmentedLog.java`](../keel-storage/src/main/java/io/keel/storage/SegmentedLog.java) | why the log is append-only even when overwriting |
