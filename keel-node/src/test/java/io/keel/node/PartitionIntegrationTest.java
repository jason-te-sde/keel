package io.keel.node;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * Three nodes whose links to each other run through {@link LinkProxy}, so one node can be cut off
 * the way a firewall cuts it off: packets dropped, nothing refused.
 *
 * <p>The simulator partitions nodes constantly, but it hands messages from one core to another
 * directly, so it cannot see what a silently unreachable peer does to the node's own sending. A
 * killed peer is not the same test: its connections are refused at once.
 *
 * <p>The client talks to every node directly, as a client on another network path would.
 */
@Timeout(value = 90, unit = TimeUnit.SECONDS)
class PartitionIntegrationTest {

    private static final Duration TICK = Duration.ofMillis(20);

    @TempDir Path root;

    private final List<KeelNode> nodes = new ArrayList<>();
    private final List<KeelClient> clients = new ArrayList<>();
    /** Proxy for the link from the first node to the second, keyed by that pair. */
    private final Map<List<Long>, LinkProxy> links = new LinkedHashMap<>();
    private final Map<Long, String> direct = new LinkedHashMap<>();

    @AfterEach
    void tearDown() {
        clients.forEach(KeelClient::close);
        nodes.forEach(KeelNode::close);
        links.values().forEach(LinkProxy::close);
    }

    @Test
    @DisplayName("a follower cut off by a partition does not stop the other two from committing")
    void partitionedFollowerDoesNotStallTheCluster() throws Exception {
        startCluster(3);
        long follower = followerId();
        try (Writer writer = new Writer()) {
            int healthy = writer.countOver(Duration.ofSeconds(2));
            assertTrue(healthy > 0, "the healthy cluster acknowledged no writes at all");

            isolate(follower);
            Thread.sleep(1_000);
            int partitioned = writer.countOver(Duration.ofSeconds(2));

            assertTrue(
                    partitioned * 4 >= healthy,
                    "with node "
                            + follower
                            + " cut off, the other two still form a quorum, but writes fell from "
                            + healthy
                            + " to "
                            + partitioned
                            + " in two seconds");
        }
    }

    @Test
    @DisplayName("a leader cut off by a partition is replaced, and the new leader keeps committing")
    void partitionedLeaderIsReplaced() throws Exception {
        startCluster(3);
        long oldLeader = leaderIdOrZero();
        try (Writer writer = new Writer()) {
            int healthy = writer.countOver(Duration.ofSeconds(2));
            assertTrue(healthy > 0, "the healthy cluster acknowledged no writes at all");

            isolate(oldLeader);
            await(() -> leaderAmong(oldLeader) != 0, "a new leader among the two connected nodes");
            // Long enough for the client to give up on the old leader, whose writes cannot commit.
            Thread.sleep(4_000);
            int partitioned = writer.countOver(Duration.ofSeconds(2));

            assertTrue(
                    partitioned * 4 >= healthy,
                    "with the old leader "
                            + oldLeader
                            + " cut off and node "
                            + leaderAmong(oldLeader)
                            + " leading, writes fell from "
                            + healthy
                            + " to "
                            + partitioned
                            + " in two seconds");
        }
    }

    /** Writes one key after another from its own thread, counting acknowledgements. */
    private final class Writer implements AutoCloseable {
        private final AtomicInteger acknowledged = new AtomicInteger();
        private final AtomicBoolean writing = new AtomicBoolean(true);
        private final Thread thread;

        Writer() {
            KeelClient client = new KeelClient(direct, 3_000);
            clients.add(client);
            client.openSession();
            thread =
                    Thread.ofPlatform()
                            .daemon()
                            .start(
                                    () -> {
                                        for (int i = 0; writing.get(); i++) {
                                            try {
                                                client.put("key-" + (i % 32), "value-" + i);
                                                acknowledged.incrementAndGet();
                                            } catch (RuntimeException e) {
                                                // Not acknowledged, so not counted.
                                            }
                                        }
                                    });
        }

        int countOver(Duration window) throws InterruptedException {
            int start = acknowledged.get();
            Thread.sleep(window.toMillis());
            return acknowledged.get() - start;
        }

        @Override
        public void close() {
            writing.set(false);
            links.values().forEach(LinkProxy::resume);
            try {
                thread.join(10_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    // ---------------------------------------------------------------------------------------------

    /** Starts a cluster in which every node reaches every other only through a proxy. */
    private void startCluster(int size) throws IOException {
        List<Integer> ports = freePorts(size);
        for (int i = 0; i < size; i++) {
            direct.put((long) (i + 1), "127.0.0.1:" + ports.get(i));
        }
        for (long id : direct.keySet()) {
            Map<Long, String> book = new LinkedHashMap<>();
            for (long peer : direct.keySet()) {
                if (peer == id) {
                    book.put(id, direct.get(id));
                } else {
                    LinkProxy link = new LinkProxy(ports.get((int) peer - 1));
                    links.put(List.of(id, peer), link);
                    book.put(peer, "127.0.0.1:" + link.port());
                }
            }
            nodes.add(KeelNode.open(optionsFor(id, book)).start());
        }
        await(() -> leaderIdOrZero() != 0, "the cluster to elect a leader");
    }

    private NodeOptions optionsFor(long id, Map<Long, String> book) {
        return new NodeOptions(
                id,
                book,
                Set.of(),
                root.resolve("node-" + id),
                TICK,
                10,
                1,
                Duration.ofSeconds(5),
                null,
                1_000,
                0,
                SecurityOptions.none());
    }

    /** Pauses every link into and out of {@code id}. */
    private void isolate(long id) {
        links.forEach(
                (pair, link) -> {
                    if (pair.contains(id)) {
                        link.pause();
                    }
                });
    }

    /** The node other than {@code excluded} that reports itself leader, or 0. */
    private long leaderAmong(long excluded) {
        for (KeelNode node : nodes) {
            if (node.nodeId() != excluded && node.status().isLeader()) {
                return node.nodeId();
            }
        }
        return 0;
    }

    private long followerId() {
        long leader = leaderIdOrZero();
        return nodes.stream()
                .map(KeelNode::nodeId)
                .filter(id -> id != leader)
                .findFirst()
                .orElseThrow();
    }

    private long leaderIdOrZero() {
        long found = 0;
        for (KeelNode node : nodes) {
            if (node.status().isLeader()) {
                if (found != 0) {
                    return 0;
                }
                found = node.nodeId();
            }
        }
        return found;
    }

    private void await(BooleanSupplier condition, String what) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(25);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                fail("interrupted while waiting for " + what);
            }
        }
        fail("timed out waiting for " + what);
    }

    private static List<Integer> freePorts(int count) throws IOException {
        List<Integer> ports = new ArrayList<>(count);
        List<ServerSocket> sockets = new ArrayList<>(count);
        try {
            for (int i = 0; i < count; i++) {
                ServerSocket socket = new ServerSocket(0);
                sockets.add(socket);
                ports.add(socket.getLocalPort());
            }
        } finally {
            for (ServerSocket socket : sockets) {
                socket.close();
            }
        }
        return ports;
    }
}
