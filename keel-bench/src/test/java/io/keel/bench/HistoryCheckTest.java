package io.keel.bench;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.keel.bench.HistoryCheck.Outcome;
import io.keel.bench.HistoryCheck.Verdict;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class HistoryCheckTest {

    @Test
    @DisplayName("a sequential history of puts, reads and compare-and-swaps is linearizable")
    void sequentialHistoryPasses() {
        List<Recorded> ops =
                List.of(
                        Recorded.get(0, 1, "k", Recorded.ABSENT, 0, 1),
                        Recorded.put(1, 1, "k", "a", 2, 3),
                        Recorded.get(2, 2, "k", "a", 4, 5),
                        Recorded.cas(3, 2, "k", "a", "b", true, 6, 7),
                        Recorded.cas(4, 1, "k", "a", "c", false, 8, 9),
                        Recorded.get(5, 1, "k", "b", 10, 11));

        Verdict verdict = HistoryCheck.check(ops);

        assertEquals(Outcome.LINEARIZABLE, verdict.outcome(), verdict.detail());
        assertEquals(6, verdict.operations());
    }

    @Test
    @DisplayName("a read that returns a value older than an acknowledged write is rejected")
    void staleReadIsRejected() {
        // The put of "b" completed at 5, before the read was invoked at 6, so "a" is impossible.
        List<Recorded> ops =
                List.of(
                        Recorded.put(0, 1, "k", "a", 0, 1),
                        Recorded.put(1, 1, "k", "b", 4, 5),
                        Recorded.get(2, 2, "k", "a", 6, 7));

        Verdict verdict = HistoryCheck.check(ops);

        assertEquals(Outcome.NOT_LINEARIZABLE, verdict.outcome());
        assertTrue(verdict.detail().contains("k"), "the counterexample names the key: " + verdict.detail());
    }

    @Test
    @DisplayName("a read that overlaps the write may return either value")
    void overlappingReadMayGoEitherWay() {
        List<Recorded> ops =
                List.of(
                        Recorded.put(0, 1, "k", "a", 0, 1),
                        Recorded.put(1, 1, "k", "b", 4, 9),
                        Recorded.get(2, 2, "k", "a", 5, 6),
                        Recorded.get(3, 3, "k", "b", 5, 7));

        assertEquals(Outcome.LINEARIZABLE, HistoryCheck.check(ops).outcome());
    }

    @Test
    @DisplayName("a write that threw is tried both ways: a later read may or may not see it")
    void unknownWriteIsTriedBothWays() {
        List<Recorded> seen =
                List.of(
                        Recorded.put(0, 1, "k", "a", 0, 1),
                        Recorded.put(1, 1, "k", "b", 2, Recorded.UNKNOWN),
                        Recorded.get(2, 2, "k", "b", 10, 11));
        List<Recorded> notSeen =
                List.of(
                        Recorded.put(0, 1, "k", "a", 0, 1),
                        Recorded.put(1, 1, "k", "b", 2, Recorded.UNKNOWN),
                        Recorded.get(2, 2, "k", "a", 10, 11));

        Verdict applied = HistoryCheck.check(seen);
        Verdict dropped = HistoryCheck.check(notSeen);

        assertEquals(Outcome.LINEARIZABLE, applied.outcome(), applied.detail());
        assertEquals(Outcome.LINEARIZABLE, dropped.outcome(), dropped.detail());
        assertEquals(1, applied.unknownWrites());
    }

    @Test
    @DisplayName("an unknown write still cannot explain a value nobody wrote")
    void unknownWriteIsNotARubberStamp() {
        List<Recorded> ops =
                List.of(
                        Recorded.put(0, 1, "k", "a", 0, 1),
                        Recorded.put(1, 1, "k", "b", 2, Recorded.UNKNOWN),
                        Recorded.get(2, 2, "k", "z", 10, 11));

        assertEquals(Outcome.NOT_LINEARIZABLE, HistoryCheck.check(ops).outcome());
    }

    @Test
    @DisplayName("a read whose outcome is unknown is dropped, not used as a constraint")
    void failedReadIsDropped() {
        List<Recorded> ops =
                List.of(
                        Recorded.put(0, 1, "k", "a", 0, 1),
                        Recorded.get(1, 2, "k", "nonsense", 2, Recorded.UNKNOWN),
                        Recorded.get(2, 2, "k", "a", 3, 4));

        Verdict verdict = HistoryCheck.check(ops);

        assertEquals(Outcome.LINEARIZABLE, verdict.outcome(), verdict.detail());
        assertEquals(1, verdict.droppedReads());
        assertEquals(2, verdict.operations());
    }

    @Test
    @DisplayName("keys are independent: a violation on one key is found among many clean ones")
    void violationAmongManyKeys() {
        List<Recorded> ops = new ArrayList<>();
        int id = 0;
        for (int key = 0; key < 50; key++) {
            ops.add(Recorded.put(id++, 1, "k" + key, "v" + key, key * 10L, key * 10L + 1));
            ops.add(Recorded.get(id++, 2, "k" + key, "v" + key, key * 10L + 2, key * 10L + 3));
        }
        ops.add(Recorded.get(id, 3, "k7", Recorded.ABSENT, 1_000, 1_001));

        Verdict verdict = HistoryCheck.check(ops);

        assertEquals(Outcome.NOT_LINEARIZABLE, verdict.outcome());
        assertTrue(verdict.detail().contains("k7"), verdict.detail());
    }

    @Test
    @DisplayName("a search that overflows its stack is reported as not checked, never as a verdict")
    void overflowIsNotAVerdict() {
        List<Recorded> ops = new ArrayList<>();
        for (int i = 0; i < 10_000; i++) {
            ops.add(Recorded.put(i, 1, "k", "v" + i, 2L * i, 2L * i + 1));
        }

        Verdict verdict = HistoryCheck.check(ops, 64 * 1024);

        assertEquals(Outcome.NOT_CHECKED, verdict.outcome(), verdict.detail());
        assertTrue(verdict.detail().contains("stack"), verdict.detail());
    }

    @Test
    @DisplayName("a long single-key history is checked without overflowing the stack")
    void longHistory() {
        List<Recorded> ops = new ArrayList<>();
        for (int i = 0; i < 10_000; i++) {
            ops.add(Recorded.put(2 * i, 1, "k", "v" + i, 4L * i, 4L * i + 1));
            ops.add(Recorded.get(2 * i + 1, 2, "k", "v" + i, 4L * i + 2, 4L * i + 3));
        }

        Verdict verdict = HistoryCheck.check(ops);

        assertEquals(Outcome.LINEARIZABLE, verdict.outcome(), verdict.detail());
    }
}
