# keel

[![CI](https://github.com/jason-te-sde/keel/actions/workflows/ci.yml/badge.svg)](https://github.com/jason-te-sde/keel/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue)](LICENSE)
[![Javadoc](https://img.shields.io/badge/docs-javadoc-blue)](https://jason-te-sde.github.io/keel/)

keel is a distributed key-value store in Java, built on an implementation of Raft written from
scratch. Reads and writes are linearizable, and a cluster keeps serving while a majority of its
nodes is up.

The consensus core is a pure state machine: no threads, no clock, no I/O. A seeded simulator drives
whole clusters through partitions, crashes and message loss and checks Raft's safety properties
after every step, and a linearizability checker verifies the histories that clients observed.

## Features

- Leader election, log replication, pre-vote, check-quorum, snapshots and single-node membership changes
- Linearizable reads through ReadIndex, served by the leader or by followers
- Exactly-once writes through replicated client sessions
- Segmented, checksummed write-ahead log; state machine in memory or in RocksDB
- Mutual TLS between nodes, token-authenticated clients, Prometheus metrics and health checks
- A deterministic simulator and linearizability checker you can run against your own state machine

## Quick start

With Docker:

```bash
docker compose up -d --wait                 # three nodes, health-checked
docker compose run --rm keelctl status
```

Or with JDK 21+ and Maven 3.9+:

```bash
mvn package -DskipTests
./scripts/local-cluster.sh                  # three nodes on ports 9001-9003
```

`local-cluster.sh` prints the full `keelctl` command line. A session that kills the leader:

```console
$ keelctl --cluster=$CLUSTER status
node 1  FOLLOWER  term=1  leader=2  commit=1  applied=1  keys=0
node 2  LEADER    term=1  leader=2  commit=1  applied=1  keys=0
node 3  FOLLOWER  term=1  leader=2  commit=1  applied=1  keys=0

$ keelctl --cluster=$CLUSTER put greeting hello
ok

$ kill -9 <pid of node 2>

$ keelctl --cluster=$CLUSTER status
node 1  LEADER    term=2  leader=1  commit=6  applied=6  keys=1
node 2  unreachable (Connection refused)
node 3  FOLLOWER  term=2  leader=1  commit=6  applied=6  keys=1

$ keelctl --cluster=$CLUSTER get greeting
hello
```

A node refuses to listen on a non-loopback address without TLS and a client token, unless
`--insecure` is passed. [`docs/operations.md`](docs/operations.md) covers deployment.

Each GitHub release has the runnable server jar attached. To use the modules as a library, run
`mvn install` and add the one you need. They are not on Maven Central yet.

```xml
<dependency>
  <groupId>io.github.jason-te-sde</groupId>
  <artifactId>keel-raft</artifactId>
  <version>0.3.1</version>
</dependency>
```

```
keel-proto      wire and on-disk schemas
keel-raft       consensus core: no threads, no clock, no I/O, no locks
keel-storage    segmented write-ahead log and compaction
keel-kv         key-value state machine and client sessions
keel-testkit    deterministic simulator, invariant checks, linearizability checker
keel-node       gRPC transport, server, client and CLI
keel-bench      load generator and history recorder for cluster measurements
```

## Performance

Three nodes on three DigitalOcean `c-4` machines (4 dedicated vCPU, local SSD) in one region, 64
closed-loop clients, median of three 30-second runs. The two builds on either side of the
asynchronous-send change (#86) ran interleaved on the same machines.

| Workload | Before #86 | After #86 |
| --- | ---: | ---: |
| Linearizable reads from the leader | 3,962/s | 6,598/s |
| Linearizable reads from followers | 2,451/s | 5,412/s |
| Stale reads from all nodes | 26,379/s | 24,910/s |

On the first cluster run, 740,893 client operations recorded under 106 process kills, 15 network
partitions and a membership change were all accepted by the linearizability checker. From a leader
kill to the next acknowledged write took 2.26 s at the median of 20 kills.

[`docs/benchmarks.md`](docs/benchmarks.md) has the write numbers, the laptop microbenchmarks and the
method.

## Documentation

- [Architecture](docs/architecture.md): layering, threads, the durability boundary, what is implemented
- [Testing](docs/testing.md): test layers, simulator invariants, the bugs the tests found
- [Operations](docs/operations.md): configuration, tuning, monitoring, backup, upgrades
- [Benchmarks](docs/benchmarks.md) and [cluster measurements](docs/measurements/2026-12-cluster.md)
- [Design notes](docs/design/): one per decision, with the rejected alternatives
- [API reference](https://jason-te-sde.github.io/keel/), [changelog](CHANGELOG.md), [security](SECURITY.md)

## Limitations

- One Raft group per cluster. There is no sharding.
- No joint consensus, leader leases, leader transfer or learners
  ([scope](docs/design/0004-scope.md)).
- Proposals are not batched, so each write costs about one `fsync`. Writes saturated near 400/s on
  the first cluster run.
- Every linearizable read costs the leader a heartbeat round, so follower reads do not raise the
  read ceiling.
- Before 1.0, the wire and on-disk formats may change between minor versions.

## License

MIT
