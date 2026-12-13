package io.keel.bench;

import java.util.Arrays;

/**
 * Every latency sample of a run, kept rather than bucketed.
 *
 * <p>A run of a few minutes produces at most a few million samples, which fit in memory as longs. Keeping
 * them all means a percentile is an exact nearest-rank value over what was observed, not an
 * approximation from a histogram whose bucket boundaries would also have to be justified.
 *
 * <p>Not thread safe: each worker owns one, and they are merged after the run.
 */
public final class Latencies {

    private long[] samples = new long[1024];
    private int count;
    private boolean sorted = true;

    /** Adds one sample, in nanoseconds. */
    public void record(long nanos) {
        if (count == samples.length) {
            samples = Arrays.copyOf(samples, samples.length * 2);
        }
        samples[count++] = nanos;
        sorted = false;
    }

    /** Adds every sample of {@code other}. */
    public void addAll(Latencies other) {
        for (int i = 0; i < other.count; i++) {
            record(other.samples[i]);
        }
    }

    /** Number of samples recorded. */
    public int count() {
        return count;
    }

    /**
     * The nearest-rank percentile: the smallest sample such that at least {@code p} percent of
     * samples are no larger. Zero when there are no samples.
     *
     * @param p a percentile in (0, 100]
     */
    public long percentile(double p) {
        if (p <= 0 || p > 100) {
            throw new IllegalArgumentException("percentile must be in (0, 100], got " + p);
        }
        if (count == 0) {
            return 0;
        }
        sort();
        int rank = (int) Math.ceil(p / 100.0 * count);
        return samples[Math.max(rank, 1) - 1];
    }

    /** The largest sample, or zero when there are none. */
    public long max() {
        return count == 0 ? 0 : percentile(100);
    }

    private void sort() {
        if (!sorted) {
            Arrays.sort(samples, 0, count);
            sorted = true;
        }
    }
}
