package io.keel.bench;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class LatenciesTest {

    @Test
    @DisplayName("percentiles are nearest-rank over every sample")
    void nearestRank() {
        Latencies latencies = new Latencies();
        // Recorded out of order on purpose: sorting is the class's job, not the caller's.
        for (int i = 100; i >= 1; i--) {
            latencies.record(i);
        }

        assertEquals(100, latencies.count());
        assertEquals(50, latencies.percentile(50), "p50 of 1..100");
        assertEquals(95, latencies.percentile(95), "p95 of 1..100");
        assertEquals(99, latencies.percentile(99), "p99 of 1..100");
        assertEquals(100, latencies.percentile(100), "p100 is the maximum");
        assertEquals(100, latencies.max());
    }

    @Test
    @DisplayName("a small sample rounds up rather than interpolating")
    void smallSample() {
        Latencies latencies = new Latencies();
        latencies.record(10);
        latencies.record(20);
        latencies.record(30);

        // ceil(0.99 * 3) = 3: p99 of three samples is the largest, not something between them.
        assertEquals(30, latencies.percentile(99));
        assertEquals(20, latencies.percentile(50));
    }

    @Test
    @DisplayName("an empty sample reports zero instead of throwing")
    void empty() {
        Latencies latencies = new Latencies();
        assertEquals(0, latencies.count());
        assertEquals(0, latencies.percentile(99));
        assertEquals(0, latencies.max());
    }

    @Test
    @DisplayName("samples recorded after a percentile was read are still counted")
    void recordAfterRead() {
        Latencies latencies = new Latencies();
        latencies.record(5);
        assertEquals(5, latencies.percentile(50));
        latencies.record(1);
        assertEquals(1, latencies.percentile(50), "the new, smaller sample must be seen");
    }
}
