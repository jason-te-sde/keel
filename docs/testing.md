# Testing

## The four layers

New code lands in the cheapest layer that can catch its bugs.

| Layer | Where | Covers |
| --- | --- | --- |
| Unit | each module's `src/test/java` | one method, one state transition |
| Deterministic network | `keel-raft`, `TestCluster` | multi-node exchange, no clocks, no threads |
| Simulation | `keel-testkit` | seeded fault injection, invariants after every step |
| Integration | `keel-node` | three nodes, real sockets, real files |

302 tests on `main` at `d667d84` (CI run 50594294848), one of them a benchmark that is off by
default. Line coverage per module in that run's coverage job: `keel-raft` 81.6%, `keel-node` 82.3%,
`keel-storage` 86.3%, `keel-kv` 87.9%, `keel-bench` 89.2%, `keel-testkit` 94.3%. Coverage is a
smoke alarm, not a goal: the untested remainder is mostly `toString` and unreachable
defensive branches, and a number near 100% usually means someone wrote tests for
`toString`.

## Rules that are actually enforced

- **No test sleeps waiting for progress.** The deterministic layers have no clock at all;
  the integration tests poll a condition with a deadline. A loaded CI runner makes a test
  slower, never flakier.
- **Anything randomized takes a seed and prints it on failure.** A red test that cannot be
  replayed is close to worthless.
- **Assertions carry a message naming the state**, not just the expected value.
- **Chaos tests assert the run was hostile**: messages dropped, proposals made, invariants
  checked once per tick. A safety suite that passes because the cluster sat idle is the
  classic false negative, and it is the failure mode this project is most exposed to.

## What the simulator asserts

After **every step**, not at the end of a run. A cluster that elects two leaders in one
term and then recovers looks perfectly healthy by the time a run finishes.

| Property | Paper | Meaning |
| --- | --- | --- |
| Election Safety | 5.2 | at most one leader per term |
| Log Matching | 5.3 | equal `(index, term)` implies identical prefixes |
| State Machine Safety | 5.4.3 | no two replicas apply different commands at one index, and no replica rewrites what it applied |
| Term monotonicity | — | a node's term never decreases, including across a crash |
| Commit monotonicity | — | a node's commit index never decreases |

The last two are not in the paper's list. A violation means a persisted value was lost,
and they fail much closer to the cause than the properties above would.

The checker is stateful, because several of these are claims about history rather than
about an instant. It remembers what each node applied so it can notice a committed prefix
being rewritten after a restart.

`InvariantsTest` tests the checker itself against fabricated states, including two cases
it must *not* flag: two leaders in different terms, and a restarted node replaying its log
from the start. A checker that fired on those would be useless under exactly the
conditions it exists for.

## What the linearizability checker adds

Invariants confirm the replicas agree with each other. That is not the property a user
cares about. A store can keep every replica byte-identical and still hand a client a
value that no sequential execution allows, which is exactly what a read served by a
deposed leader looks like.

The checker takes a recorded history — each operation with an invocation time, a
completion time or none, an input, and an output — and searches for an order the
sequential model accepts. Two things make it affordable:

- **Per-key decomposition.** A key-value store is a composition of independent registers
  and linearizability is compositional, so one intractable search becomes many small ones.
  `decompositionAgreesWithTheFullSearch` checks that claim rather than assuming it.
- **Memoization on (state, remaining).** Without it the search revisits the same position
  along every permutation that reaches it.

Operations whose outcome the client never learned are tried both ways: applied, and never
applied. There is also a test that this generosity does not extend to accepting any
response at all.

A clean verdict on the correct read path proves nothing about the checker on its own. So
`SimLinearizabilityTest` also runs the simulator with the read path deliberately broken, in
exactly the way a naive implementation breaks it, and asserts that the checker rejects the
resulting history.

## Outside the simulator

The same checker has been run once on histories that real clients recorded against a real cluster:
three machines, process kills, network partitions and a membership change, 12 histories and 740,893
operations, all accepted, with a deliberately stale control rejected. That run is a measurement, not
part of this suite, and nothing re-runs it on a change. The protocol, the results, and the list of
faults it did not inject are in [`docs/measurements/`](measurements/2026-12-cluster.md).

That run found a bug this suite could not: a partition that cut off one follower stopped the whole
cluster, because one silent peer could tie up all of the node's sending. The simulator hands
messages between cores directly, so it never exercises the node's sending. `PartitionIntegrationTest`
now covers it at the node level, with three nodes whose links run through TCP relays that can be
paused the way a firewall drops packets.

## Reproducing a failure

Simulation failures print the seed and tick:

```
Election Safety violated at tick 412 (seed 8123): term 7 has two leaders: nodes 2 and 5
```

That seed reproduces the run exactly, including message latencies and every fault
decision. Add it to the seed list in the relevant test so it is replayed on every run
afterwards.

```
# one seed, verbose
mvn test -Dtest=SimTest -Dsurefire.failIfNoSpecifiedTests=false

# wide sweep
mvn install -DskipTests
mvn test -pl keel-testkit -Dkeel.sim.seeds=2000 -Dtest=SoakTest \
    -Dsurefire.failIfNoSpecifiedTests=false
```

The scheduled nightly workflow runs 2,000 seeds (`nightly.yml`; a manual dispatch can set another
count). It failed on seed 1695 on 4 August 2026; while fixing that, a local sweep widened from 500
seeds to 10,000 found the other violations in the v0.3.1 changelog. After the fixes, 10,000 seeds
passed on the laptop (81 s, [benchmarks](benchmarks.md#on-a-laptop)) and in one dispatched run of the workflow (106.7 s on the
hosted runner); that wider sweep is not part of the nightly. Locally, 200 seeds is 240,000 invariant checks in
about three seconds.

## Bugs the tests found

| Bug | What caught it |
| --- | --- |
| A snapshot install discarded entries the receiver had acknowledged. When the entry at the snapshot's boundary already matches, the prefix below it matches too and there is nothing to install; discarding threw away entries above the boundary that a leader had already counted toward a quorum, leaving a committed entry on a minority and letting a node without it win the next election. | The nightly soak, which runs 2,000 seeds. Seed 1695. |
| A heartbeat committed an entry the node had never matched. The commit index was clamped to the receiver's own last index, but a heartbeat carries no evidence of what the log below it holds, so after a leader change the node applied a command the cluster never agreed on. | A local sweep widened from 500 seeds to 10,000 while fixing 1695. Seed 1537. |
| Snapshot metadata misdescribed its own boundary. The boundary index came from the state machine, which only sees client commands, and the term from the last entry applied of any kind. Across a term change those describe different entries, so the snapshot advertised a term its boundary did not have and every receiver failed the match check, reaching the first bug's failure mode by feeding the fix bad input. | That local sweep, two fixes later. Seed 2626, traced through the leader's own view of the quorum at the moment it committed: `matches[1=41 2=0 3=41 4=40 5=42]`, where node 3 held nothing at index 41. |
| A leader counted its own undurable entries toward a quorum, so an entry could be reported committed before it would survive the leader's own crash. | Found while chasing the one above; caught by unit tests when the fix broke single-node clusters, which have no reply to trigger a commit check. |
| Inverted pre-vote term check. A granted pre-vote made the candidate step down, so multi-node clusters could never elect anyone. | The first election test, before the branch had a commit. |
| A lost probe stalled a follower forever. Nothing cleared the paused flag, so a node that crashed mid-probe silently stopped receiving entries even after it came back. | Designing the crash test, before writing it. |
| Segments were replayed in base-index order. A superseding append can create a lower-numbered segment later, so replay resurrected overwritten entries. | A differential test against the in-memory store. No hand-written test came near it. |
| Per-JVM nondeterminism. Membership lived in a set whose iteration order the JDK randomizes per JVM, so message ordering differed between JVMs. | The two-JDK CI matrix. The in-process determinism check could not see it. |
| A compaction marker discarded entries above its own boundary on replay, losing the log tail on every restart after a compaction. | A storage test written alongside compaction. |
| Log Matching compared by list position. Once nodes compact at different points their logs start at different indexes, so the checker compared index 5 against index 1. | Enabling compaction in the simulator, which failed at eight seeds at once. |
| A single-node cluster could not commit anything. `maybeCommit` only ran when a reply arrived, and a lone voter is its own majority that nobody ever replies to. It committed its election no-op and then nothing. | Writing a backup test, which was the first thing to run one node and write to it. |
| An orphaned Javadoc comment. JDK 25 has a lint JDK 21 does not, so `-Werror` failed on exactly one job. | The two-JDK matrix, for the second time. |

Bugs found on the real cluster rather than by this suite (the partition stall fixed in #86, and the
repeated snapshot installs fixed in #91) are described in
[`measurements/2026-12-cluster.md`](measurements/2026-12-cluster.md).

## What this suite does not cover

Stated because a testing document that only lists strengths is marketing.

- **Compaction is exercised, but not adversarially enough.** The simulator compacts on a
  threshold of 8 to 16 entries so every seed crosses the snapshot paths, and the soak asserts
  snapshots happened. What it does not do is inject a *failure* during compaction: a crash
  between writing a snapshot and compacting the log, or a snapshot arriving at a follower that
  is mid-append.
- **Membership changes are tested for the rules, not for the interleavings.** Adding, removing,
  a leader removing itself, a rejected second change, and survival across both replay and
  snapshot are all covered. Membership changes happening *while* the cluster is partitioning and
  crashing are not part of the random fault set yet, and that is where the remaining risk is.
- **The simulator does not serialize anything.** It hands core messages straight from one
  node to another, so a codec bug is only caught by the integration tests. That is a
  deliberate split: serialization bugs are shallow and consensus bugs are not.
- **The simulated disk models sync boundaries, not the disk.** Unsynced writes vanish on a
  crash, which is the property the core depends on, but there is no torn-sector or
  reordered-write injection. The real log's recovery is tested separately by corrupting
  bytes in files by hand.
- **Crash injection is process-level, not thread-level.** A node dies between ticks. A real
  process can die between two instructions inside a `Ready` drain, and the simulator cannot
  express that yet.
- **No clock skew.** The core reads no clock, so there is nothing for skew to affect. That
  changes the moment leader leases are added, and it is the main reason they are not.
- **Performance is measured, not tested.** The throughput numbers come from a benchmark
  that is disabled by default; nothing fails a build if it regresses.
