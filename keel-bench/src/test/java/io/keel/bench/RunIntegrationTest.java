package io.keel.bench;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.keel.bench.HistoryCheck.Outcome;
import io.keel.bench.HistoryCheck.Verdict;
import io.keel.bench.Recorded.Kind;
import io.keel.bench.Report.FailoverTrial;
import io.keel.node.KeelNode;
import io.keel.node.NodeOptions;
import io.keel.node.SecurityOptions;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * The whole harness against three in-process nodes on real sockets.
 *
 * <p>What the cloud runs depend on, checked where it is cheap: that the engine records a history the
 * checker accepts while a leader is killed and restarted, that a failover trial comes out of it, and
 * that a membership change under load is recorded and caught up. Faults here close and reopen a
 * {@link KeelNode} instead of running a command, which is the only part the cloud runs do differently.
 */
@Timeout(value = 120, unit = TimeUnit.SECONDS)
class RunIntegrationTest {

    private static final Duration TICK = Duration.ofMillis(20);

    @TempDir Path root;

    private final Map<Long, KeelNode> running = new ConcurrentHashMap<>();
    private final Map<Long, String> book = new LinkedHashMap<>();

    @AfterEach
    void tearDown() {
        running.values().forEach(KeelNode::close);
    }

    @Test
    @DisplayName("a history recorded while the leader is killed and restarted is linearizable")
    void leaderKillHistory() {
        Map<Long, String> cluster = startCluster(3);

        Run.Result result =
                Run.execute(
                        Run.Config.builder(cluster, new InProcessFaults())
                                .workers(6)
                                .duration(Duration.ofSeconds(5))
                                .mix(Mix.parse("get:5,put:4,cas:1"))
                                .readFrom(Run.ReadFrom.ALL)
                                .keys(8)
                                .valueBytes(16)
                                .seed(7)
                                .deadlineMillis(1_000)
                                .schedule(Schedule.parse(List.of("1 kill leader", "3 start last")))
                                .build());

        // Only rules out a run that recorded next to nothing, which would make the verdict below vacuous.
        // How many operations fit in five seconds is the runner's business: a shared CI machine running
        // test classes in parallel recorded 151 here once. What makes the history worth checking is
        // asserted after this: a compare-and-swap applied and a write acknowledged after the failover.
        assertTrue(result.ops().size() > 50, "the run should have been busy: " + result.ops().size() + " ops");
        assertTrue(
                result.ops().stream().anyMatch(op -> op.kind() == Kind.CAS && "applied".equals(op.result())),
                "some compare-and-swaps should have applied, or the mix exercised nothing");
        Event kill =
                result.events().stream().filter(e -> e.type() == Event.Type.KILL).findFirst().orElseThrow();
        assertTrue(kill.leader(), "the schedule asked for the leader");

        List<FailoverTrial> trials = Report.failovers(result.ops(), result.events());
        assertEquals(1, trials.size());
        assertTrue(trials.get(0).electionNanos() > 0, "another node should have been seen leading: " + trials);
        assertTrue(trials.get(0).firstWriteNanos() > 0, "a write should have been acknowledged after: " + trials);

        Verdict verdict = HistoryCheck.check(result.ops());
        assertEquals(Outcome.LINEARIZABLE, verdict.outcome(), verdict.detail());
    }

    @Test
    @DisplayName("a voter removed and a new one added under load: both recorded, and the new one catches up")
    void membershipChangeUnderLoad() {
        Map<Long, String> cluster = startCluster(3);
        String fourth = "127.0.0.1:" + freePort();

        Run.Result result =
                Run.execute(
                        Run.Config.builder(cluster, new InProcessFaults())
                                .workers(4)
                                .duration(Duration.ofSeconds(5))
                                .mix(Mix.parse("get:5,put:4,cas:1"))
                                .readFrom(Run.ReadFrom.ALL)
                                .keys(8)
                                .valueBytes(16)
                                .seed(11)
                                .deadlineMillis(1_000)
                                .schedule(
                                        Schedule.parse(
                                                List.of(
                                                        "1 remove follower",
                                                        "2 start 4",
                                                        "2.2 add 4 " + fourth)))
                                .build());

        assertTrue(result.events().stream().anyMatch(e -> e.type() == Event.Type.REMOVE), result.events().toString());
        assertTrue(result.events().stream().anyMatch(e -> e.type() == Event.Type.ADD), result.events().toString());
        assertTrue(
                result.events().stream().anyMatch(e -> e.type() == Event.Type.CAUGHT_UP && e.node() == 4),
                "node 4 should have reached the leader's commit index: " + result.events());

        Verdict verdict = HistoryCheck.check(result.ops());
        assertEquals(Outcome.LINEARIZABLE, verdict.outcome(), verdict.detail());
    }

    @Test
    @DisplayName("reads bound to followers are served by followers, and the summary counts them")
    void followerReads() {
        Map<Long, String> cluster = startCluster(3);

        Run.Result result =
                Run.execute(
                        Run.Config.builder(cluster, new InProcessFaults())
                                .workers(4)
                                .duration(Duration.ofSeconds(2))
                                .mix(Mix.parse("get:1"))
                                .readFrom(Run.ReadFrom.FOLLOWERS)
                                .preload(true)
                                .keys(16)
                                .valueBytes(16)
                                .seed(3)
                                .build());

        List<Report.KindSummary> summary =
                Report.summarize(result.ops(), result.measureFrom(), result.measureTo(), result.failedReads());
        Report.KindSummary gets = summary.stream().filter(s -> s.kind() == Kind.GET).findFirst().orElseThrow();
        assertTrue(gets.acknowledged() > 100, "reads should have been served: " + gets);
        assertTrue(
                result.ops().stream()
                        .filter(op -> op.kind() == Kind.GET && op.outcomeKnown())
                        .noneMatch(op -> Recorded.ABSENT.equals(op.result())),
                "preloading should have given every key a value");
        assertEquals(Outcome.LINEARIZABLE, HistoryCheck.check(result.ops()).outcome());
    }

    // ---------------------------------------------------------------------------------------------

    private Map<Long, String> startCluster(int size) {
        for (long id = 1; id <= size; id++) {
            book.put(id, "127.0.0.1:" + freePort());
        }
        Map<Long, String> cluster = new LinkedHashMap<>(book);
        for (long id : cluster.keySet()) {
            open(id, cluster);
        }
        return cluster;
    }

    private void open(long id, Map<Long, String> cluster) {
        // Every voter in the address book, exactly as keeld builds its options from --cluster: a new
        // node lists itself and therefore starts out believing it is a voter.
        NodeOptions options =
                new NodeOptions(
                        id,
                        cluster,
                        Set.of(),
                        root.resolve("node-" + id),
                        TICK,
                        10,
                        1,
                        Duration.ofSeconds(5),
                        null,
                        12,
                        0,
                        SecurityOptions.none());
        running.put(id, KeelNode.open(options).start());
    }

    private static int freePort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Faults applied to in-process nodes: a kill closes the node, a start reopens its data directory. */
    private final class InProcessFaults implements Faults {

        @Override
        public int kill(long node) {
            KeelNode victim = running.remove(node);
            if (victim != null) {
                victim.close();
            }
            return 0;
        }

        @Override
        public int start(long node) {
            if (!book.containsKey(node)) {
                throw new IllegalStateException("node " + node + " has no address; add it to the schedule");
            }
            open(node, new LinkedHashMap<>(book));
            return 0;
        }

        @Override
        public int partition(long node) {
            throw new UnsupportedOperationException("in-process nodes cannot be partitioned");
        }

        @Override
        public int heal(long node) {
            throw new UnsupportedOperationException("in-process nodes cannot be partitioned");
        }

        @Override
        public int exec(String command) {
            return 0;
        }

        @Override
        public void learn(long node, String address) {
            book.put(node, address);
        }
    }
}
