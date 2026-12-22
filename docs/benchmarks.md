# Benchmarks

Two sets of numbers: microbenchmarks on a laptop, and end-to-end runs on a three-machine cluster.
The cluster runs have their own protocol and full results in
[`measurements/2026-12-cluster.md`](measurements/2026-12-cluster.md); this page summarizes them.

## On a real cluster

Three DigitalOcean `c-4` machines (4 dedicated vCPU, local SSD) in one region, private network,
no TLS, closed-loop clients on one of the three machines. The
[protocol](measurements/2026-12-cluster-protocol.md) was committed before the run, and the
[results](measurements/2026-12-cluster.md) hold every table, the raw output, and the deviations.

### First run (13 December 2026, `35ca1c2`)

| | 3 nodes | 5 nodes on 3 machines |
| --- | ---: | ---: |
| Put, one client | 191/s, p50 5.05 ms, p99 7.96 ms | 168/s, p50 5.77 ms |
| Put, saturated | ~400/s | ~235/s |
| Linearizable read from the leader, one client | p50 0.90 ms | p50 1.06 ms |
| Linearizable reads at 64 clients, from leader / from followers | 3,339/s / 2,829/s | 1,569/s / 1,388/s |
| Stale reads at 64 clients, all nodes | 17,958/s | 18,734/s |
| Leader kill issued to first acknowledged write, p50 / max of 20 | 2.26 s / 4.41 s | 1.88 s / 2.93 s |

Twelve client histories recorded on that cluster, 740,893 operations under process kills, network
partitions and a membership change, were all accepted by the linearizability checker, and the
deliberately stale control was rejected both times. That is evidence under those faults, not
Jepsen-style testing.

### The partition stall and its fix

The run also caught an availability bug, now fixed and re-measured
([#86](https://github.com/jason-te-sde/keel/pull/86)): a partition that cut off a single follower
used to stop the whole cluster until it healed, because one silent peer could tie up every thread
the node sent with. Raft messages now go out asynchronously, and a test that runs three nodes
through pausable network links holds the cluster to it. Re-run on the same kind of cluster with the
same partition schedule, a cut-off follower now leaves throughput at 0.90 to 1.12 of its normal
level, against 0.00 to 0.01 before, and every history stayed linearizable. The same change doubled
linearizable reads at 64 clients, to 6,848/s from the leader and 5,914/s from followers
([re-test](measurements/2026-12-cluster.md#re-test-after-the-fix)).

### Same-hardware A/B of the sending fix (20 December 2026)

The builds before (`a9b9995`) and after (`19ebd15`) #86, interleaved on one set of three `c-4`
machines, three repetitions each, median with range
([A/B](measurements/2026-12-cluster.md#same-hardware-ab-of-the-sending-fix)):

| 3 nodes, 64 clients | before #86 | after #86 | ratio |
| --- | ---: | ---: | ---: |
| Linearizable reads from the leader | 3,962/s (2,522–3,973) | 6,598/s (6,556–6,737) | 1.67 |
| Linearizable reads from followers | 2,451/s (2,295–2,918) | 5,412/s (4,697–5,707) | 2.21 |
| Stale reads, all nodes | 26,379/s (25,017–27,288) | 24,910/s (24,595–28,812) | 0.94 |

Every repetition of the fix was above every one without it on both linearizable read workloads.
The write control missed its criterion because the old build stalled under load on these machines;
the results page explains why, and why the write "gains" in its table are not faster writing.

### Ceilings that remain

Writes cost about one `fsync` each, because nothing batches proposals yet, and every linearizable
read costs the leader a heartbeat round, so follower reads do not raise the read ceiling.

## On a laptop

Measured on an Apple M-series laptop, APFS, JDK 21, at v0.3.1. Every figure has the command that
produced it. Test counts and coverage are in [`testing.md`](testing.md).

| | |
| --- | --- |
| Simulation throughput | 149,149 ticks/s |
| Soak run, after the v0.3.1 fixes (the nightly runs 2,000 seeds) | 10,000 seeds, 12,000,000 invariant checks, 572,141 snapshots, 81 s, zero violations |
| Log append, no fsync | 108,081 entries/s (26.4 MiB/s) |
| Log append, fsync per batch of 64 | 19,708 entries/s (4.8 MiB/s) |
| Log append, fsync per entry | 328 entries/s |
| Hand-written Java | 9,899 lines main, 6,048 lines test |
| Runtime dependencies | Protobuf, gRPC, RocksDB, SLF4J |

```bash
mvn verify -Dcoverage                                       # tests + coverage
mvn install -DskipTests && mvn test -pl keel-testkit \
    -Dkeel.sim.seeds=200 -Dtest=SoakTest \
    -Dsurefire.failIfNoSpecifiedTests=false                 # soak
mvn test -Dkeel.bench=true -Dtest=SegmentedLogThroughputTest \
    -Dsurefire.failIfNoSpecifiedTests=false                 # log throughput
```

The log append rows matter most. A durable write costs about 3 ms on this hardware, so batching a
whole `Ready` into one fsync is worth roughly 60x. That measurement is why the core hands the driver
a batch instead of a stream of instructions. On a real cluster the node drains a batch after every
proposal, so under load a batch rarely holds more than one write, and the gain is not yet collected
(see the ceilings above).

The unsynced figure moves by a factor of two between runs on a laptop. The two fsync rows are
stable, and they are the ones that describe what the store promises.
