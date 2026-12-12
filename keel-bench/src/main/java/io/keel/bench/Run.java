package io.keel.bench;

import com.google.protobuf.ByteString;
import io.keel.bench.Recorded.Kind;
import io.keel.node.KeelClient;
import io.keel.proto.service.StatusResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

/**
 * Drives a cluster with closed-loop workers while a schedule of faults runs, and records everything.
 *
 * <p>Three kinds of thread, all reading one clock:
 *
 * <ul>
 *   <li><b>Workers</b>, each with one request outstanding. Writes go through a client that knows the
 *       whole cluster and follows leader hints, with a session so a retried write applies once. Reads go
 *       through a client bound to a single node, which is what makes "who served this read" a setting
 *       rather than an accident of which node answered first.
 *   <li><b>Pollers</b>, one per node, asking for its status every 10 ms. A node seen leading a term
 *       for the first time becomes a {@link Event.Type#LEADER} event, which is where election times
 *       come from. The polls go through the node's own thread like any request, so they cost it a
 *       little; at 100 a second per node, that is small next to the workload.
 *   <li><b>The schedule</b>, one thread running each step at its time and recording when its command
 *       was issued and when it returned.
 * </ul>
 */
public final class Run {

    private static final long POLL_INTERVAL_NANOS = 10_000_000L;
    private static final long POLL_DEADLINE_MILLIS = 200;
    private static final long LEADER_WAIT_NANOS = 30_000_000_000L;
    private static final long CATCH_UP_WAIT_NANOS = 120_000_000_000L;

    private Run() {}

    /** Which node a worker's reads go to. */
    public enum ReadFrom {
        /** The node leading when the run started. */
        LEADER,
        /** Worker {@code i} reads from follower {@code i mod F}, followers as of the start. */
        FOLLOWERS,
        /** Worker {@code i} reads from node {@code i mod N}. */
        ALL
    }

    /**
     * Everything a run needs. Built with {@link #builder}.
     *
     * @param cluster the voters at the start, id to {@code host:port}
     * @param faults how faults are applied
     * @param workers closed-loop workers
     * @param warmup time at the start excluded from the measured window
     * @param duration the measured window
     * @param mix operations and their weights
     * @param linearReads ReadIndex reads when true, whatever the node holds when false
     * @param readFrom which node each worker reads from
     * @param preload write every key once before the run starts
     * @param keys keys {@code k0 .. k<keys-1>}, chosen uniformly
     * @param valueBytes length of every value written
     * @param seed seeds every worker's choices
     * @param deadlineMillis per-attempt deadline of the clients
     * @param schedule faults and membership changes, timed from the start of the run
     * @param protect nodes never partitioned, because the client shares their machine
     */
    public record Config(
            Map<Long, String> cluster,
            Faults faults,
            int workers,
            Duration warmup,
            Duration duration,
            Mix mix,
            boolean linearReads,
            ReadFrom readFrom,
            boolean preload,
            int keys,
            int valueBytes,
            long seed,
            long deadlineMillis,
            Schedule schedule,
            Set<Long> protect) {

        /** A builder with the defaults the protocol uses for E1. */
        public static Builder builder(Map<Long, String> cluster, Faults faults) {
            return new Builder(cluster, faults);
        }
    }

    /** Builds a {@link Config}. Every setter returns the builder. */
    public static final class Builder {
        private final Map<Long, String> cluster;
        private final Faults faults;
        private int workers = 16;
        private Duration warmup = Duration.ZERO;
        private Duration duration = Duration.ofSeconds(30);
        private Mix mix = Mix.parse("put:1");
        private boolean linearReads = true;
        private ReadFrom readFrom = ReadFrom.ALL;
        private boolean preload;
        private int keys = 10_000;
        private int valueBytes = 64;
        private long seed = 1;
        private long deadlineMillis = 2_000;
        private Schedule schedule = Schedule.none();
        private Set<Long> protect = Set.of();

        private Builder(Map<Long, String> cluster, Faults faults) {
            this.cluster = new LinkedHashMap<>(cluster);
            this.faults = faults;
        }

        /** Number of closed-loop workers. */
        public Builder workers(int workers) {
            this.workers = workers;
            return this;
        }

        /** Time excluded from the measured window at the start. */
        public Builder warmup(Duration warmup) {
            this.warmup = warmup;
            return this;
        }

        /** Length of the measured window. */
        public Builder duration(Duration duration) {
            this.duration = duration;
            return this;
        }

        /** Operations and weights. */
        public Builder mix(Mix mix) {
            this.mix = mix;
            return this;
        }

        /** ReadIndex reads when true, local reads when false. */
        public Builder linearReads(boolean linearReads) {
            this.linearReads = linearReads;
            return this;
        }

        /** Which node each worker reads from. */
        public Builder readFrom(ReadFrom readFrom) {
            this.readFrom = readFrom;
            return this;
        }

        /** Write every key once before starting. */
        public Builder preload(boolean preload) {
            this.preload = preload;
            return this;
        }

        /** Size of the key space. */
        public Builder keys(int keys) {
            this.keys = keys;
            return this;
        }

        /** Length of each value written. */
        public Builder valueBytes(int valueBytes) {
            this.valueBytes = valueBytes;
            return this;
        }

        /** Seed for every worker's choices. */
        public Builder seed(long seed) {
            this.seed = seed;
            return this;
        }

        /** Per-attempt client deadline. */
        public Builder deadlineMillis(long deadlineMillis) {
            this.deadlineMillis = deadlineMillis;
            return this;
        }

        /** Faults to apply. */
        public Builder schedule(Schedule schedule) {
            this.schedule = schedule;
            return this;
        }

        /** Nodes never partitioned. */
        public Builder protect(Set<Long> protect) {
            this.protect = Set.copyOf(protect);
            return this;
        }

        /** Validates and builds. */
        public Config build() {
            if (workers < 1 || keys < 1 || valueBytes < 1) {
                throw new IllegalArgumentException("workers, keys and value bytes must be positive");
            }
            return new Config(
                    cluster, faults, workers, warmup, duration, mix, linearReads, readFrom, preload, keys,
                    valueBytes, seed, deadlineMillis, schedule, protect);
        }
    }

    /**
     * What a run recorded.
     *
     * @param ops every operation, ordered by invocation
     * @param events every fault, membership change and leader observation, ordered by start
     * @param failedReads reads that failed and were therefore left out of {@code ops}
     * @param origin the clock reading the run's schedule is timed from
     * @param measureFrom start of the measured window
     * @param measureTo end of the measured window
     * @param readers the node each worker's reads were bound to
     */
    public record Result(
            List<Recorded> ops,
            List<Event> events,
            int failedReads,
            long origin,
            long measureFrom,
            long measureTo,
            Map<Integer, Long> readers) {}

    /** Runs to completion and returns what was recorded. */
    public static Result execute(Config config) {
        return new Engine(config).run();
    }

    /** The state of one run. Separate from {@link Run} so nothing outlives it. */
    private static final class Engine {
        private final Config config;
        private final Map<Long, String> book = new ConcurrentHashMap<>();
        private final Map<Long, StatusResponse> latest = new ConcurrentHashMap<>();
        private final List<Event> events = Collections.synchronizedList(new ArrayList<>());
        private final AtomicInteger ids = new AtomicInteger();
        private final AtomicInteger failedReads = new AtomicInteger();
        private final Set<Long> down = ConcurrentHashMap.newKeySet();
        private final List<Thread> background = Collections.synchronizedList(new ArrayList<>());
        private volatile boolean polling = true;
        private long lastTarget;

        Engine(Config config) {
            this.config = config;
            book.putAll(config.cluster());
            config.schedule().addedAddresses().forEach(book::put);
            config.schedule().addedAddresses().forEach(config.faults()::learn);
        }

        Result run() {
            long origin = System.nanoTime();
            List<Thread> pollers = new ArrayList<>();
            for (long id : book.keySet()) {
                pollers.add(start("poller-" + id, () -> poll(id)));
            }
            try {
                long leader = awaitLeader(origin + LEADER_WAIT_NANOS);
                if (leader == 0) {
                    throw new IllegalStateException("no leader within 30s; statuses " + latest);
                }
                return measure(origin, leader);
            } finally {
                polling = false;
                pollers.forEach(Engine::join);
            }
        }

        private Result measure(long origin, long leader) {
            int n = config.workers();
            List<KeelClient> clients = new ArrayList<>();
            List<List<Recorded>> perWorker = new ArrayList<>();
            List<Worker> workers = new ArrayList<>();
            List<Long> readers = readTargets(leader);
            Map<Integer, Long> readerOf = new LinkedHashMap<>();
            try {
                for (int i = 0; i < n; i++) {
                    KeelClient writer = new KeelClient(new LinkedHashMap<>(book), config.deadlineMillis());
                    long target = readers.get(i % readers.size());
                    readerOf.put(i, target);
                    KeelClient reader = new KeelClient(Map.of(target, book.get(target)), config.deadlineMillis());
                    clients.add(writer);
                    clients.add(reader);
                    writer.openSession();
                    List<Recorded> ops = new ArrayList<>();
                    perWorker.add(ops);
                    workers.add(new Worker(i, writer, reader, ops, new Random(config.seed() * 1_000_003L + i)));
                }

                if (config.preload()) {
                    List<Thread> loaders = new ArrayList<>();
                    for (Worker worker : workers) {
                        loaders.add(start("preload-" + worker.index, () -> worker.preload(n)));
                    }
                    loaders.forEach(Engine::join);
                }

                long runStart = System.nanoTime();
                long measureFrom = runStart + config.warmup().toNanos();
                long runEnd = measureFrom + config.duration().toNanos();

                Thread schedule = start("schedule", () -> runSchedule(runStart, runEnd));
                List<Thread> threads = new ArrayList<>();
                for (Worker worker : workers) {
                    threads.add(start("worker-" + worker.index, () -> worker.loop(runEnd)));
                }
                threads.forEach(Engine::join);
                join(schedule);
                List<Thread> waiting;
                synchronized (background) {
                    waiting = new ArrayList<>(background);
                }
                waiting.forEach(Engine::join);

                List<Recorded> ops = new ArrayList<>();
                perWorker.forEach(ops::addAll);
                ops.sort(Comparator.comparingLong(Recorded::invoked).thenComparingInt(Recorded::id));
                List<Event> all;
                synchronized (events) {
                    all = new ArrayList<>(events);
                }
                all.sort(Comparator.comparingLong(Event::started));
                return new Result(ops, all, failedReads.get(), runStart, measureFrom, runEnd, Map.copyOf(readerOf));
            } finally {
                clients.forEach(KeelClient::close);
            }
        }

        private List<Long> readTargets(long leader) {
            List<Long> voters = new ArrayList<>(config.cluster().keySet());
            return switch (config.readFrom()) {
                case LEADER -> List.of(leader);
                case ALL -> voters;
                case FOLLOWERS -> {
                    voters.remove(leader);
                    yield voters;
                }
            };
        }

        // -----------------------------------------------------------------------------------------
        // Status polling
        // -----------------------------------------------------------------------------------------

        private void poll(long id) {
            Map<Long, Long> leaderTerms = new HashMap<>();
            try (KeelClient client = new KeelClient(Map.of(id, book.get(id)), POLL_DEADLINE_MILLIS)) {
                long next = System.nanoTime();
                while (polling) {
                    long sent = System.nanoTime();
                    try {
                        StatusResponse status = client.status(id);
                        long received = System.nanoTime();
                        latest.put(id, status);
                        if ("LEADER".equals(status.getRole())
                                && leaderTerms.putIfAbsent(status.getTerm(), sent) == null) {
                            events.add(
                                    new Event(sent, received, Event.Type.LEADER, id, true, "term=" + status.getTerm()));
                        }
                    } catch (RuntimeException e) {
                        latest.remove(id);
                    }
                    next += POLL_INTERVAL_NANOS;
                    long wait = next - System.nanoTime();
                    if (wait > 0) {
                        LockSupport.parkNanos(wait);
                    } else {
                        next = System.nanoTime();
                    }
                }
            }
        }

        /** The node reporting itself leader in the highest term, or 0. */
        private long leader() {
            long best = 0;
            long bestTerm = -1;
            for (Map.Entry<Long, StatusResponse> e : latest.entrySet()) {
                StatusResponse s = e.getValue();
                if ("LEADER".equals(s.getRole()) && s.getTerm() > bestTerm && !down.contains(e.getKey())) {
                    best = e.getKey();
                    bestTerm = s.getTerm();
                }
            }
            return best;
        }

        private long awaitLeader(long deadline) {
            while (System.nanoTime() < deadline) {
                long leader = leader();
                if (leader != 0) {
                    return leader;
                }
                LockSupport.parkNanos(POLL_INTERVAL_NANOS);
            }
            return 0;
        }

        private List<Long> voters() {
            StatusResponse status = latest.get(leader());
            List<Long> voters =
                    status == null ? new ArrayList<>(config.cluster().keySet()) : new ArrayList<>(status.getVotersList());
            Collections.sort(voters);
            return voters;
        }

        // -----------------------------------------------------------------------------------------
        // The schedule
        // -----------------------------------------------------------------------------------------

        private void runSchedule(long runStart, long runEnd) {
            Random random = new Random(config.seed());
            for (Schedule.Step step : config.schedule().steps()) {
                long at = runStart + step.atMillis() * 1_000_000L;
                if (at >= runEnd) {
                    return;
                }
                while (System.nanoTime() < at) {
                    LockSupport.parkNanos(at - System.nanoTime());
                }
                apply(step, random);
            }
        }

        private void apply(Schedule.Step step, Random random) {
            switch (step.action()) {
                case EXEC -> {
                    long t0 = System.nanoTime();
                    int code = config.faults().exec(step.argument());
                    events.add(new Event(t0, System.nanoTime(), Event.Type.EXEC, 0, false, "exit=" + code));
                }
                case ADD -> add(step.argument());
                default -> {
                    // Waiting only when the choice depends on who leads: restarting the node just
                    // killed must not wait for the election that kill started.
                    boolean needsLeader = Set.of("leader", "follower").contains(step.argument());
                    long leader = needsLeader ? awaitLeader(System.nanoTime() + 5_000_000_000L) : leader();
                    Target target = choose(step, leader, random);
                    if (target.node == 0) {
                        long now = System.nanoTime();
                        events.add(new Event(now, now, typeOf(step.action()), 0, false, "skipped: " + target.note));
                        return;
                    }
                    lastTarget = target.node;
                    boolean wasLeader = target.node == leader;
                    long t0 = System.nanoTime();
                    String detail = target.note;
                    try {
                        detail += switch (step.action()) {
                            case KILL -> {
                                int code = config.faults().kill(target.node);
                                down.add(target.node);
                                yield "exit=" + code;
                            }
                            case START -> {
                                int code = config.faults().start(target.node);
                                down.remove(target.node);
                                yield "exit=" + code;
                            }
                            case PARTITION -> "exit=" + config.faults().partition(target.node);
                            case HEAL -> "exit=" + config.faults().heal(target.node);
                            case REMOVE -> "voters=" + admin(c -> c.removeMember(target.node));
                            default -> throw new AssertionError(step.action());
                        };
                    } catch (RuntimeException e) {
                        detail += "failed: " + e.getMessage();
                    }
                    events.add(
                            new Event(t0, System.nanoTime(), typeOf(step.action()), target.node, wasLeader, detail));
                }
            }
        }

        private record Target(long node, String note) {}

        private Target choose(Schedule.Step step, long leader, Random random) {
            String selector = step.argument();
            List<Long> live = new ArrayList<>(voters());
            live.removeAll(down);
            if (step.action() == Schedule.Action.PARTITION) {
                live.removeAll(config.protect());
            }
            long node;
            String note = "";
            switch (selector) {
                case "last" -> node = lastTarget;
                case "leader" -> {
                    node = leader;
                    if (step.action() == Schedule.Action.PARTITION && config.protect().contains(leader)) {
                        live.remove(leader);
                        node = live.isEmpty() ? 0 : live.get(random.nextInt(live.size()));
                        note = "leader " + leader + " is protected, chose follower; ";
                    }
                }
                case "follower" -> {
                    live.remove(leader);
                    node = live.isEmpty() ? 0 : live.get(random.nextInt(live.size()));
                }
                case "any" -> node = live.isEmpty() ? 0 : live.get(random.nextInt(live.size()));
                default -> node = Long.parseLong(selector);
            }
            if (node == 0) {
                note += "no node matched '" + selector + "'";
            }
            return new Target(node, note);
        }

        private static Event.Type typeOf(Schedule.Action action) {
            return switch (action) {
                case KILL -> Event.Type.KILL;
                case START -> Event.Type.START;
                case PARTITION -> Event.Type.PARTITION;
                case HEAL -> Event.Type.HEAL;
                case REMOVE -> Event.Type.REMOVE;
                case ADD -> Event.Type.ADD;
                case EXEC -> Event.Type.EXEC;
            };
        }

        private void add(String argument) {
            String[] parts = argument.split("\\s+");
            long id = Long.parseLong(parts[0]);
            String address = parts[1];
            long t0 = System.nanoTime();
            String detail;
            boolean added = false;
            try {
                detail = "voters=" + admin(c -> c.addMember(id, address));
                added = true;
            } catch (RuntimeException e) {
                detail = "failed: " + e.getMessage();
            }
            long t1 = System.nanoTime();
            events.add(new Event(t0, t1, Event.Type.ADD, id, false, detail));
            if (added) {
                StatusResponse leaderStatus = latest.get(leader());
                long target = leaderStatus == null ? 0 : leaderStatus.getCommitIndex();
                background.add(start("catch-up-" + id, () -> awaitCatchUp(id, target, t1)));
            }
        }

        private void awaitCatchUp(long id, long commit, long from) {
            long deadline = from + CATCH_UP_WAIT_NANOS;
            while (System.nanoTime() < deadline) {
                StatusResponse status = latest.get(id);
                if (status != null && status.getAppliedIndex() >= commit) {
                    long now = System.nanoTime();
                    events.add(
                            new Event(from, now, Event.Type.CAUGHT_UP, id, false, "applied>=" + commit));
                    return;
                }
                LockSupport.parkNanos(POLL_INTERVAL_NANOS);
            }
        }

        private <T> T admin(java.util.function.Function<KeelClient, T> call) {
            try (KeelClient client = new KeelClient(new LinkedHashMap<>(book), config.deadlineMillis())) {
                return call.apply(client);
            }
        }

        // -----------------------------------------------------------------------------------------
        // Workers
        // -----------------------------------------------------------------------------------------

        private final class Worker {
            final int index;
            final KeelClient writer;
            final KeelClient reader;
            final List<Recorded> ops;
            final Random random;
            final Map<String, String> lastSeen = new HashMap<>();
            long sequence;

            Worker(int index, KeelClient writer, KeelClient reader, List<Recorded> ops, Random random) {
                this.index = index;
                this.writer = writer;
                this.reader = reader;
                this.ops = ops;
                this.random = random;
            }

            void preload(int stride) {
                for (int k = index; k < config.keys(); k += stride) {
                    put("k" + k);
                }
            }

            void loop(long until) {
                while (System.nanoTime() < until) {
                    String key = "k" + random.nextInt(config.keys());
                    switch (config.mix().next(random)) {
                        case GET -> get(key);
                        case PUT -> put(key);
                        case CAS -> cas(key);
                    }
                }
            }

            private void get(String key) {
                long t0 = System.nanoTime();
                try {
                    Optional<ByteString> value = reader.get(ByteString.copyFromUtf8(key), config.linearReads());
                    long t1 = System.nanoTime();
                    String result = value.map(ByteString::toStringUtf8).orElse(Recorded.ABSENT);
                    ops.add(Recorded.get(ids.getAndIncrement(), index, key, result, t0, t1));
                    lastSeen.put(key, result);
                } catch (RuntimeException e) {
                    failedReads.incrementAndGet();
                }
            }

            private void put(String key) {
                String value = nextValue();
                long t0 = System.nanoTime();
                try {
                    writer.put(key, value);
                    ops.add(Recorded.put(ids.getAndIncrement(), index, key, value, t0, System.nanoTime()));
                    lastSeen.put(key, value);
                } catch (RuntimeException e) {
                    ops.add(Recorded.put(ids.getAndIncrement(), index, key, value, t0, Recorded.UNKNOWN));
                    lastSeen.remove(key);
                }
            }

            private void cas(String key) {
                String expected = lastSeen.getOrDefault(key, Recorded.ABSENT);
                String value = nextValue();
                long t0 = System.nanoTime();
                try {
                    boolean applied =
                            writer.compareAndSwap(key, Recorded.ABSENT.equals(expected) ? null : expected, value);
                    ops.add(Recorded.cas(ids.getAndIncrement(), index, key, expected, value, applied, t0, System.nanoTime()));
                    if (applied) {
                        lastSeen.put(key, value);
                    }
                } catch (RuntimeException e) {
                    ops.add(Recorded.cas(ids.getAndIncrement(), index, key, expected, value, false, t0, Recorded.UNKNOWN));
                    lastSeen.remove(key);
                }
            }

            /** A value no other write produces, padded to the configured length. */
            private String nextValue() {
                StringBuilder value = new StringBuilder("w").append(index).append('-').append(++sequence);
                while (value.length() < config.valueBytes()) {
                    value.append('x');
                }
                return value.toString();
            }
        }

        // -----------------------------------------------------------------------------------------

        private static Thread start(String name, Runnable body) {
            Thread thread = new Thread(body, "bench-" + name);
            thread.setDaemon(true);
            thread.start();
            return thread;
        }

        private static void join(Thread thread) {
            try {
                thread.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted while waiting for " + thread.getName(), e);
            }
        }
    }
}
