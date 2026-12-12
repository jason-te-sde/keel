package io.keel.bench;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.keel.bench.Recorded.Kind;
import io.keel.bench.Report.FailoverTrial;
import io.keel.bench.Report.KindSummary;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class ReportTest {

    private static final long MS = 1_000_000L;
    private static final long S = 1_000 * MS;

    @Test
    @DisplayName("throughput and latency count only acknowledged operations inside the window")
    void summaryCountsTheWindowOnly() {
        List<Recorded> ops = new ArrayList<>();
        // Warm-up, before the window: ignored.
        ops.add(Recorded.put(0, 1, "k", "w", 0, 2 * MS));
        // Ten puts of 1..10 ms inside a 1 s window starting at 1 s.
        for (int i = 1; i <= 10; i++) {
            ops.add(Recorded.put(i, 1, "k", "v" + i, S + i * 10 * MS, S + i * 10 * MS + i * MS));
        }
        // An unknown write inside the window counts as unknown, not as a sample.
        ops.add(Recorded.put(11, 2, "k", "u", S + 500 * MS, Recorded.UNKNOWN));

        List<KindSummary> summary = Report.summarize(ops, S, 2 * S, 3);

        KindSummary puts = summary.stream().filter(s -> s.kind() == Kind.PUT).findFirst().orElseThrow();
        assertEquals(10, puts.acknowledged());
        assertEquals(1, puts.unknown());
        assertEquals(10.0, puts.perSecond(), 1e-9);
        assertEquals(5 * MS, puts.p50Nanos());
        assertEquals(10 * MS, puts.p99Nanos());
        assertEquals(3, summary.stream().filter(s -> s.kind() == Kind.GET).findFirst().orElseThrow().failed(),
                "failed reads are reported even though they are not in the history");
    }

    @Test
    @DisplayName("the timeline buckets acknowledged operations by completion second")
    void timeline() {
        List<Recorded> ops =
                List.of(
                        Recorded.put(0, 1, "k", "a", 0, 100 * MS),
                        Recorded.get(1, 1, "k", "a", 0, 900 * MS),
                        Recorded.put(2, 1, "k", "b", S, S + 1),
                        Recorded.put(3, 1, "k", "c", S, Recorded.UNKNOWN),
                        Recorded.put(4, 1, "k", "d", 2 * S, 3 * S + 5));

        assertArrayEquals(new int[] {2, 1, 0, 1}, Report.timeline(ops, 0, 4));
    }

    @Test
    @DisplayName("a failover trial is measured from the moment the kill was issued")
    void failoverTrial() {
        long killIssued = 10 * S;
        long killReturned = killIssued + 3 * MS;
        List<Event> events =
                List.of(
                        new Event(killIssued, killReturned, Event.Type.KILL, 1, true, ""),
                        new Event(killReturned + 400 * MS, killReturned + 400 * MS, Event.Type.LEADER, 2, true, "term=3"),
                        new Event(killReturned + 8 * S, killReturned + 8 * S + 2 * MS, Event.Type.START, 1, false, ""));
        List<Recorded> ops =
                List.of(
                        // The last write acknowledged before the kill was issued.
                        Recorded.put(0, 1, "k", "a", killIssued - 20 * MS, killIssued - 5 * MS),
                        // Invoked before the kill and retried through it: counts for the gap only.
                        Recorded.put(1, 2, "k", "b", killIssued - 1 * MS, killReturned + 450 * MS),
                        // The first write invoked after the kill returned.
                        Recorded.put(2, 3, "k", "c", killReturned + 100 * MS, killReturned + 480 * MS),
                        Recorded.put(3, 3, "k", "d", killReturned + 490 * MS, killReturned + 495 * MS));

        List<FailoverTrial> trials = Report.failovers(ops, events);

        assertEquals(1, trials.size());
        FailoverTrial trial = trials.get(0);
        assertEquals(1, trial.victim());
        assertEquals(3 * MS, trial.killCommandNanos());
        assertEquals(403 * MS, trial.electionNanos());
        assertEquals(483 * MS, trial.firstWriteNanos());
        assertEquals((killReturned + 450 * MS) - (killIssued - 5 * MS), trial.writeGapNanos());
    }

    @Test
    @DisplayName("killing a follower is not a failover trial, and the old leader's own report does not count")
    void onlyLeaderKillsAreTrials() {
        List<Event> events =
                List.of(
                        new Event(0, 1, Event.Type.KILL, 3, false, ""),
                        new Event(5 * S, 5 * S + 1, Event.Type.KILL, 1, true, ""),
                        // A stale observation of the victim itself must not end the election.
                        new Event(5 * S + 10 * MS, 5 * S + 10 * MS, Event.Type.LEADER, 1, true, "term=2"),
                        new Event(5 * S + 700 * MS, 5 * S + 700 * MS, Event.Type.LEADER, 2, true, "term=3"));

        List<FailoverTrial> trials = Report.failovers(List.of(), events);

        assertEquals(1, trials.size());
        assertEquals(700 * MS, trials.get(0).electionNanos());
        assertEquals(FailoverTrial.NOT_OBSERVED, trials.get(0).firstWriteNanos(),
                "no write was acknowledged, which is reported rather than invented");
    }

    @Test
    @DisplayName("a new leader seen while a slow kill command was still running is not missed")
    void leaderSeenDuringTheKillCommand() {
        List<Event> events =
                List.of(
                        new Event(0, S, Event.Type.KILL, 1, true, ""),
                        new Event(600 * MS, 600 * MS, Event.Type.LEADER, 2, true, "term=2"));

        List<FailoverTrial> trials = Report.failovers(List.of(), events);

        assertEquals(600 * MS, trials.get(0).electionNanos());
        assertEquals(S, trials.get(0).killCommandNanos(), "the uncertainty is reported with it");
    }

    @Test
    @DisplayName("a trial looks no further than the next kill")
    void trialStopsAtTheNextKill() {
        List<Event> events =
                List.of(
                        new Event(0, 1, Event.Type.KILL, 1, true, ""),
                        new Event(10 * S, 10 * S + 1, Event.Type.KILL, 2, true, ""),
                        new Event(10 * S + 300 * MS, 10 * S + 300 * MS, Event.Type.LEADER, 3, true, "term=5"));

        List<FailoverTrial> trials = Report.failovers(List.of(), events);

        assertEquals(2, trials.size());
        assertEquals(FailoverTrial.NOT_OBSERVED, trials.get(0).electionNanos(),
                "the leader elected after the second kill belongs to the second trial");
        assertTrue(trials.get(1).electionNanos() > 0);
    }
}
