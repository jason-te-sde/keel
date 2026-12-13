package io.keel.bench;

import io.keel.bench.HistoryCheck.Verdict;
import io.keel.bench.Recorded.Kind;
import io.keel.bench.Report.FailoverTrial;
import io.keel.bench.Report.KindSummary;
import io.keel.node.KeelClient;
import java.io.IOException;
import java.io.PrintStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * The command line.
 *
 * <pre>
 *   keel-bench run   --cluster=1=10.0.0.1:9001,... --out=DIR [options]
 *   keel-bench check --history=DIR/history.tsv
 * </pre>
 *
 * <p>{@code run} writes {@code history.tsv}, {@code events.tsv}, {@code kinds.tsv} and a
 * {@code summary.txt} for a person. Exit codes: 0 ran (and, with {@code --check}, was linearizable),
 * 1 not linearizable, 2 bad arguments, 3 the checker could not finish.
 */
public final class Bench {

    private static final String USAGE =
            """
            usage:
              keel-bench run --cluster=ID=HOST:PORT,... --out=DIR [options]
              keel-bench check --history=FILE

            run options:
              --workers=N            closed-loop workers (default 16)
              --warmup=SECONDS       excluded from the measured window (default 0)
              --duration=SECONDS     measured window (default 30)
              --mix=get:5,put:4,cas:1   operations and weights (default put:1)
              --read=linear|stale    ReadIndex reads or local reads (default linear)
              --read-from=leader|followers|all   which node serves each worker's reads (default all)
              --preload              write every key once before starting
              --keys=N               keys k0..k<N-1> (default 10000)
              --value-bytes=N        length of each value (default 64)
              --seed=N               seeds every worker's choices (default 1)
              --deadline-ms=N        client deadline per attempt (default 2000)
              --schedule=FILE        faults and membership changes, see Schedule
              --protect=ID,...       nodes never partitioned
              --kill-cmd=TEMPLATE    placeholders {id} {host} {port} {peers}
              --start-cmd=TEMPLATE
              --partition-cmd=TEMPLATE
              --heal-cmd=TEMPLATE
              --check                run the linearizability checker on the history;
                                     refuses to start unless every node holds no keys
            """;

    private Bench() {}

    /** Entry point. */
    public static void main(String[] args) {
        System.exit(execute(args, System.out));
    }

    /** Runs a command and returns its exit code, writing to {@code out}. */
    static int execute(String[] args, PrintStream out) {
        if (args.length == 0) {
            out.print(USAGE);
            return 2;
        }
        Map<String, String> flags = parseFlags(Arrays.copyOfRange(args, 1, args.length));
        try {
            return switch (args[0]) {
                case "run" -> run(flags, out);
                case "check" -> check(flags, out);
                default -> {
                    out.println("unknown command '" + args[0] + "'");
                    out.print(USAGE);
                    yield 2;
                }
            };
        } catch (IllegalArgumentException e) {
            out.println("error: " + e.getMessage());
            out.print(USAGE);
            return 2;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static int check(Map<String, String> flags, PrintStream out) throws IOException {
        Path history = Path.of(required(flags, "history"));
        Verdict verdict = HistoryCheck.check(HistoryFile.readOps(history));
        out.println(describe(verdict));
        return exitCode(verdict);
    }

    private static int run(Map<String, String> flags, PrintStream out) throws IOException {
        Map<Long, String> cluster = parseCluster(required(flags, "cluster"));
        Path dir = Path.of(required(flags, "out"));
        Schedule schedule = flags.containsKey("schedule") ? Schedule.read(Path.of(flags.get("schedule"))) : Schedule.none();
        ShellFaults faults =
                new ShellFaults(
                        cluster,
                        flags.get("kill-cmd"),
                        flags.get("start-cmd"),
                        flags.get("partition-cmd"),
                        flags.get("heal-cmd"));
        Run.Config config =
                Run.Config.builder(cluster, faults)
                        .workers(integer(flags, "workers", 16))
                        .warmup(Duration.ofMillis(Math.round(decimal(flags, "warmup", 0) * 1000)))
                        .duration(Duration.ofMillis(Math.round(decimal(flags, "duration", 30) * 1000)))
                        .mix(Mix.parse(flags.getOrDefault("mix", "put:1")))
                        .linearReads(!"stale".equals(flags.getOrDefault("read", "linear")))
                        .readFrom(Run.ReadFrom.valueOf(flags.getOrDefault("read-from", "all").toUpperCase(Locale.ROOT)))
                        .preload(flags.containsKey("preload"))
                        .keys(integer(flags, "keys", 10_000))
                        .valueBytes(integer(flags, "value-bytes", 64))
                        .seed(Long.parseLong(flags.getOrDefault("seed", "1")))
                        .deadlineMillis(integer(flags, "deadline-ms", 2_000))
                        .schedule(schedule)
                        .protect(parseIds(flags.getOrDefault("protect", "")))
                        .build();

        if (flags.containsKey("check")) {
            String refusal = nonEmptyStore(cluster);
            if (refusal != null) {
                out.println("error: " + refusal);
                return 2;
            }
        }

        Run.Result result = Run.execute(config);

        Files.createDirectories(dir);
        HistoryFile.writeOps(dir.resolve("history.tsv"), result.ops());
        HistoryFile.writeEvents(dir.resolve("events.tsv"), result.events());
        List<KindSummary> kinds =
                Report.summarize(result.ops(), result.measureFrom(), result.measureTo(), result.failedReads());
        writeKinds(dir.resolve("kinds.tsv"), kinds);

        StringBuilder summary = new StringBuilder();
        summary.append("keel-bench run\n")
                .append("args: ").append(String.join(" ", flags.entrySet().stream()
                        .map(e -> "--" + e.getKey() + (e.getValue().isEmpty() ? "" : "=" + e.getValue()))
                        .toList())).append('\n')
                .append(String.format(Locale.ROOT, "window: %.3f s%n%n", (result.measureTo() - result.measureFrom()) / 1e9));
        appendKinds(summary, kinds);
        appendReadsByNode(summary, result);
        appendTimeline(summary, result);
        appendFailovers(summary, result);
        appendEvents(summary, result);

        int code = 0;
        if (flags.containsKey("check")) {
            Verdict verdict = HistoryCheck.check(result.ops());
            summary.append("\nverdict: ").append(describe(verdict)).append('\n');
            code = exitCode(verdict);
        }
        Files.writeString(dir.resolve("summary.txt"), summary.toString(), StandardCharsets.UTF_8);
        out.print(summary);
        return code;
    }

    /**
     * The checker starts every key absent, so a value left by an earlier run would look like a read
     * of something never written. Returns why the run must not start, or null if no reachable node
     * holds a key.
     */
    private static String nonEmptyStore(Map<Long, String> cluster) {
        try (KeelClient client = new KeelClient(cluster, 2_000)) {
            for (long id : cluster.keySet()) {
                long keys;
                try {
                    keys = client.status(id).getKeys();
                } catch (RuntimeException unreachable) {
                    continue;
                }
                if (keys > 0) {
                    return "--check needs an empty store, but node " + id + " already holds " + keys
                            + " keys; reset the cluster first";
                }
            }
        }
        return null;
    }

    // ---------------------------------------------------------------------------------------------
    // Summary sections
    // ---------------------------------------------------------------------------------------------

    private static void appendKinds(StringBuilder out, List<KindSummary> kinds) {
        out.append(String.format(Locale.ROOT, "%-5s %12s %8s %7s %11s %8s %8s %8s %8s%n",
                "kind", "acknowledged", "unknown", "failed", "ops/s", "p50 ms", "p95 ms", "p99 ms", "max ms"));
        for (KindSummary k : kinds) {
            out.append(String.format(Locale.ROOT, "%-5s %12d %8d %7d %11.1f %8.2f %8.2f %8.2f %8.2f%n",
                    k.kind(), k.acknowledged(), k.unknown(), k.failed(), k.perSecond(),
                    ms(k.p50Nanos()), ms(k.p95Nanos()), ms(k.p99Nanos()), ms(k.maxNanos())));
        }
    }

    private static void appendReadsByNode(StringBuilder out, Run.Result result) {
        Map<Long, Latencies> byNode = new TreeMap<>();
        for (Recorded op : result.ops()) {
            if (op.kind() == Kind.GET
                    && op.outcomeKnown()
                    && op.completed() >= result.measureFrom()
                    && op.completed() < result.measureTo()) {
                byNode.computeIfAbsent(result.readers().get(op.worker()), n -> new Latencies())
                        .record(op.latencyNanos());
            }
        }
        double seconds = (result.measureTo() - result.measureFrom()) / 1e9;
        out.append(String.format(Locale.ROOT, "%nreads by node%n%-5s %12s %11s %8s %8s %8s %8s%n",
                "node", "acknowledged", "ops/s", "p50 ms", "p95 ms", "p99 ms", "max ms"));
        byNode.forEach((node, l) -> out.append(String.format(Locale.ROOT, "%-5d %12d %11.1f %8.2f %8.2f %8.2f %8.2f%n",
                node, l.count(), l.count() / seconds, ms(l.percentile(50)), ms(l.percentile(95)),
                ms(l.percentile(99)), ms(l.max()))));
    }

    private static void appendTimeline(StringBuilder out, Run.Result result) {
        int seconds = (int) Math.ceil((result.measureTo() - result.origin()) / 1e9);
        int[] timeline = Report.timeline(result.ops(), result.origin(), seconds);
        out.append("\nacknowledged per second from the start of the run\n");
        for (int i = 0; i < timeline.length; i++) {
            out.append(timeline[i]).append(i % 10 == 9 ? '\n' : ' ');
        }
        out.append('\n');
    }

    private static void appendFailovers(StringBuilder out, Run.Result result) {
        List<FailoverTrial> trials = Report.failovers(result.ops(), result.events());
        if (trials.isEmpty()) {
            return;
        }
        out.append(String.format(Locale.ROOT, "%nfailover trials, ms from the kill being issued%n%-6s %9s %9s %12s %10s%n",
                "victim", "kill cmd", "election", "first write", "write gap"));
        for (FailoverTrial t : trials) {
            out.append(String.format(Locale.ROOT, "%-6d %9.1f %9s %12s %10s%n", t.victim(), ms(t.killCommandNanos()),
                    observed(t.electionNanos()), observed(t.firstWriteNanos()), observed(t.writeGapNanos())));
        }
    }

    private static void appendEvents(StringBuilder out, Run.Result result) {
        if (result.events().isEmpty()) {
            return;
        }
        out.append(String.format(Locale.ROOT, "%nevents, seconds from the start of the run%n%9s %-9s %4s %6s %8s  %s%n",
                "at", "type", "node", "leader", "took ms", "detail"));
        for (Event e : result.events()) {
            out.append(String.format(Locale.ROOT, "%9.3f %-9s %4d %6s %8.1f  %s%n", (e.started() - result.origin()) / 1e9,
                    e.type(), e.node(), e.leader(), ms(e.finished() - e.started()), e.detail()));
        }
    }

    private static void writeKinds(Path file, List<KindSummary> kinds) throws IOException {
        StringBuilder out = new StringBuilder("kind\tacknowledged\tunknown\tfailed\tper_second\tp50_ns\tp95_ns\tp99_ns\tmax_ns\n");
        for (KindSummary k : kinds) {
            out.append(String.join("\t", k.kind().name(), Integer.toString(k.acknowledged()),
                    Integer.toString(k.unknown()), Integer.toString(k.failed()),
                    String.format(Locale.ROOT, "%.3f", k.perSecond()), Long.toString(k.p50Nanos()),
                    Long.toString(k.p95Nanos()), Long.toString(k.p99Nanos()), Long.toString(k.maxNanos())))
                    .append('\n');
        }
        Files.writeString(file, out.toString(), StandardCharsets.UTF_8);
    }

    private static String describe(Verdict v) {
        return v.outcome() + " (" + v.operations() + " operations checked, " + v.droppedReads()
                + " failed reads dropped, " + v.unknownWrites() + " writes of unknown outcome, "
                + v.statesExplored() + " states)"
                + (v.outcome() == HistoryCheck.Outcome.LINEARIZABLE ? "" : "\n" + v.detail());
    }

    private static int exitCode(Verdict verdict) {
        return switch (verdict.outcome()) {
            case LINEARIZABLE -> 0;
            case NOT_LINEARIZABLE -> 1;
            case NOT_CHECKED -> 3;
        };
    }

    private static double ms(long nanos) {
        return nanos / 1e6;
    }

    private static String observed(long nanos) {
        return nanos == FailoverTrial.NOT_OBSERVED ? "-" : String.format(Locale.ROOT, "%.1f", ms(nanos));
    }

    // ---------------------------------------------------------------------------------------------
    // Flags
    // ---------------------------------------------------------------------------------------------

    private static Map<String, String> parseFlags(String[] args) {
        Map<String, String> flags = new LinkedHashMap<>();
        for (String arg : args) {
            if (!arg.startsWith("--")) {
                throw new IllegalArgumentException("unexpected argument '" + arg + "'");
            }
            String body = arg.substring(2);
            int equals = body.indexOf('=');
            flags.put(equals < 0 ? body : body.substring(0, equals), equals < 0 ? "" : body.substring(equals + 1));
        }
        return flags;
    }

    private static String required(Map<String, String> flags, String name) {
        String value = flags.get(name);
        if (value == null || value.isEmpty()) {
            throw new IllegalArgumentException("--" + name + " is required");
        }
        return value;
    }

    private static int integer(Map<String, String> flags, String name, int fallback) {
        String value = flags.get(name);
        try {
            return value == null ? fallback : Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("--" + name + " should be a whole number, got '" + value + "'", e);
        }
    }

    private static double decimal(Map<String, String> flags, String name, double fallback) {
        String value = flags.get(name);
        try {
            return value == null ? fallback : Double.parseDouble(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("--" + name + " should be a number, got '" + value + "'", e);
        }
    }

    private static Map<Long, String> parseCluster(String spec) {
        Map<Long, String> cluster = new LinkedHashMap<>();
        for (String member : spec.split(",")) {
            String[] parts = member.trim().split("=");
            if (parts.length != 2) {
                throw new IllegalArgumentException("cluster member '" + member + "' should look like ID=HOST:PORT");
            }
            cluster.put(Long.parseLong(parts[0].trim()), parts[1].trim());
        }
        return cluster;
    }

    private static Set<Long> parseIds(String spec) {
        Set<Long> ids = new HashSet<>();
        List<String> parts = new ArrayList<>(Arrays.asList(spec.split(",")));
        parts.removeIf(String::isBlank);
        for (String part : parts) {
            ids.add(Long.parseLong(part.trim()));
        }
        return ids;
    }
}
