package io.keel.bench;

import java.util.Objects;

/**
 * One operation exactly as a worker observed it.
 *
 * <p>Times are {@code System.nanoTime()} readings from the single JVM that runs every worker, which is
 * the only reason operations from different workers can be ordered against each other at all.
 *
 * @param id unique within a run
 * @param worker the worker that issued it, one request outstanding at a time
 * @param key the key it touched
 * @param kind what was asked for
 * @param argument the value written by a put or a compare-and-swap; empty for a get
 * @param expected the value a compare-and-swap required, or {@link #ABSENT}; empty otherwise
 * @param result what came back: the value read (or {@link #ABSENT}), {@code ok} for a put,
 *     {@code applied} or {@code rejected} for a compare-and-swap, {@code ?} when unknown
 * @param invoked when the call was made
 * @param completed when it returned, or {@link #UNKNOWN} when it threw and the outcome was never learned
 */
public record Recorded(
        int id,
        int worker,
        String key,
        Kind kind,
        String argument,
        String expected,
        String result,
        long invoked,
        long completed) {

    /** The operations the workload issues. */
    public enum Kind {
        /** A read. */
        GET,
        /** An unconditional write. */
        PUT,
        /** A conditional write. */
        CAS
    }

    /** Marks an operation whose outcome the worker never learned. */
    public static final long UNKNOWN = -1L;

    /** The value of a key that holds nothing. Generated values never collide with it. */
    public static final String ABSENT = "absent";

    /** The result of an operation whose outcome is unknown. */
    public static final String UNKNOWN_RESULT = "?";

    /** Validates the fields that the checker and the reports rely on. */
    public Recorded {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(kind, "kind");
        Objects.requireNonNull(argument, "argument");
        Objects.requireNonNull(expected, "expected");
        Objects.requireNonNull(result, "result");
        if (completed != UNKNOWN && completed < invoked) {
            throw new IllegalArgumentException(
                    "operation " + id + " completed at " + completed + " before it was invoked at " + invoked);
        }
    }

    /** A read that returned {@code value}, or whose outcome is unknown when {@code completed} is unknown. */
    public static Recorded get(int id, int worker, String key, String value, long invoked, long completed) {
        return new Recorded(
                id, worker, key, Kind.GET, "", "", completed == UNKNOWN ? UNKNOWN_RESULT : value, invoked, completed);
    }

    /** A put of {@code value}, acknowledged unless {@code completed} is unknown. */
    public static Recorded put(int id, int worker, String key, String value, long invoked, long completed) {
        return new Recorded(
                id, worker, key, Kind.PUT, value, "", completed == UNKNOWN ? UNKNOWN_RESULT : "ok", invoked, completed);
    }

    /** A compare-and-swap from {@code expected} to {@code value} that reported {@code applied}. */
    public static Recorded cas(
            int id,
            int worker,
            String key,
            String expected,
            String value,
            boolean applied,
            long invoked,
            long completed) {
        String result = completed == UNKNOWN ? UNKNOWN_RESULT : applied ? "applied" : "rejected";
        return new Recorded(id, worker, key, Kind.CAS, value, expected, result, invoked, completed);
    }

    /** True when the worker learned what happened. */
    public boolean outcomeKnown() {
        return completed != UNKNOWN;
    }

    /** Time from invocation to completion; only meaningful when the outcome is known. */
    public long latencyNanos() {
        return completed - invoked;
    }
}
