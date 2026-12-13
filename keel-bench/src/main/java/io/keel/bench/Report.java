package io.keel.bench;

import io.keel.bench.Recorded.Kind;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;

/**
 * What a run measured, computed from the recorded operations and events alone.
 *
 * <p>Pure functions over the history, so a result can be recomputed from the files copied off a
 * machine, and so every number in the results document can be traced to the operations behind it.
 */
public final class Report {

    private Report() {}

    /**
     * Throughput and latency for one kind of operation inside a window.
     *
     * @param kind which operations
     * @param acknowledged operations of this kind that completed inside the window
     * @param unknown operations of this kind invoked inside the window whose outcome was never learned
     * @param failed for reads only: reads that failed and were left out of the history
     * @param perSecond acknowledged operations per second of window
     * @param p50Nanos median latency
     * @param p95Nanos 95th percentile latency
     * @param p99Nanos 99th percentile latency
     * @param maxNanos largest latency
     */
    public record KindSummary(
            Kind kind,
            int acknowledged,
            int unknown,
            int failed,
            double perSecond,
            long p50Nanos,
            long p95Nanos,
            long p99Nanos,
            long maxNanos) {}

    /**
     * Summarizes the window {@code [from, to)}.
     *
     * <p>An acknowledged operation belongs to the window it <em>completed</em> in, so a run's
     * throughput is the rate at which clients received answers. An operation of unknown outcome
     * belongs to the window it was invoked in, because it never completed.
     *
     * @param failedReads reads that failed during the run; they are not in the history, so the count
     *     arrives separately
     */
    public static List<KindSummary> summarize(List<Recorded> ops, long from, long to, int failedReads) {
        Map<Kind, Latencies> latencies = new EnumMap<>(Kind.class);
        Map<Kind, Integer> unknown = new EnumMap<>(Kind.class);
        for (Kind kind : Kind.values()) {
            latencies.put(kind, new Latencies());
            unknown.put(kind, 0);
        }
        for (Recorded op : ops) {
            if (op.outcomeKnown()) {
                if (op.completed() >= from && op.completed() < to) {
                    latencies.get(op.kind()).record(op.latencyNanos());
                }
            } else if (op.invoked() >= from && op.invoked() < to) {
                unknown.merge(op.kind(), 1, Integer::sum);
            }
        }
        double seconds = (to - from) / 1e9;
        List<KindSummary> out = new ArrayList<>();
        for (Kind kind : Kind.values()) {
            Latencies l = latencies.get(kind);
            out.add(
                    new KindSummary(
                            kind,
                            l.count(),
                            unknown.get(kind),
                            kind == Kind.GET ? failedReads : 0,
                            seconds <= 0 ? 0 : l.count() / seconds,
                            l.percentile(50),
                            l.percentile(95),
                            l.percentile(99),
                            l.max()));
        }
        return out;
    }

    /** Acknowledged operations per second, bucketed by completion time from {@code origin}. */
    public static int[] timeline(List<Recorded> ops, long origin, int seconds) {
        int[] buckets = new int[seconds];
        for (Recorded op : ops) {
            if (!op.outcomeKnown() || op.completed() < origin) {
                continue;
            }
            long second = (op.completed() - origin) / 1_000_000_000L;
            if (second < seconds) {
                buckets[(int) second]++;
            }
        }
        return buckets;
    }

    /**
     * One leader kill and what clients saw after it.
     *
     * <p>Every interval starts from the moment the kill was <em>issued</em>. The process died somewhere
     * between that and the command returning, so each interval is an upper bound on the time since
     * death, and {@link #killCommandNanos()} is how much it can overstate it by. Measuring from the
     * return instead would miss a leader elected while a slow command was still running.
     *
     * @param victim the node that was leading and was killed
     * @param killedAt when the kill was issued
     * @param killCommandNanos how long the kill command took
     * @param electionNanos until a status poll found another node leading, or {@link #NOT_OBSERVED}
     * @param firstWriteNanos until the first put invoked after the kill command returned was
     *     acknowledged, or {@link #NOT_OBSERVED}
     * @param writeGapNanos from the last put acknowledged before the kill was issued to the first
     *     acknowledged after it returned, or {@link #NOT_OBSERVED}
     */
    public record FailoverTrial(
            long victim,
            long killedAt,
            long killCommandNanos,
            long electionNanos,
            long firstWriteNanos,
            long writeGapNanos) {

        /** Nothing of the kind happened before the next kill or the end of the run. */
        public static final long NOT_OBSERVED = -1L;
    }

    /** One trial per kill of a node that was leading when it was chosen. */
    public static List<FailoverTrial> failovers(List<Recorded> ops, List<Event> events) {
        List<Event> kills = new ArrayList<>();
        for (Event event : events) {
            if (event.type() == Event.Type.KILL) {
                kills.add(event);
            }
        }
        kills.sort((a, b) -> Long.compare(a.started(), b.started()));

        List<FailoverTrial> trials = new ArrayList<>();
        for (int i = 0; i < kills.size(); i++) {
            Event kill = kills.get(i);
            if (!kill.leader()) {
                continue;
            }
            long issued = kill.started();
            long from = kill.finished();
            long until = i + 1 < kills.size() ? kills.get(i + 1).started() : Long.MAX_VALUE;

            long elected = Long.MAX_VALUE;
            for (Event event : events) {
                if (event.type() == Event.Type.LEADER
                        && event.node() != kill.node()
                        && event.started() >= issued
                        && event.started() < until) {
                    elected = Math.min(elected, event.started());
                }
            }

            long firstWrite = Long.MAX_VALUE;
            long firstAckAfter = Long.MAX_VALUE;
            long lastAckBefore = Long.MIN_VALUE;
            for (Recorded op : ops) {
                if (op.kind() != Kind.PUT || !op.outcomeKnown()) {
                    continue;
                }
                if (op.completed() < kill.started()) {
                    lastAckBefore = Math.max(lastAckBefore, op.completed());
                }
                if (op.completed() >= from && op.completed() < until) {
                    firstAckAfter = Math.min(firstAckAfter, op.completed());
                    if (op.invoked() >= from) {
                        firstWrite = Math.min(firstWrite, op.completed());
                    }
                }
            }

            trials.add(
                    new FailoverTrial(
                            kill.node(),
                            issued,
                            kill.finished() - kill.started(),
                            since(issued, elected),
                            since(issued, firstWrite),
                            lastAckBefore == Long.MIN_VALUE || firstAckAfter == Long.MAX_VALUE
                                    ? FailoverTrial.NOT_OBSERVED
                                    : firstAckAfter - lastAckBefore));
        }
        return trials;
    }

    private static long since(long from, long at) {
        return at == Long.MAX_VALUE ? FailoverTrial.NOT_OBSERVED : at - from;
    }
}
