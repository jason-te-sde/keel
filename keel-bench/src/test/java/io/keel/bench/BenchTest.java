package io.keel.bench;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.keel.node.KeelNode;
import io.keel.node.NodeOptions;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(value = 90, unit = TimeUnit.SECONDS)
class BenchTest {

    @TempDir Path dir;

    private final ByteArrayOutputStream captured = new ByteArrayOutputStream();
    private final PrintStream out = new PrintStream(captured, true, StandardCharsets.UTF_8);
    private final List<KeelNode> nodes = new ArrayList<>();

    @AfterEach
    void tearDown() {
        nodes.forEach(KeelNode::close);
    }

    private String output() {
        return captured.toString(StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("check exits 0 for a linearizable history and 1 for one that is not")
    void checkExitCodes() throws IOException {
        Path good = dir.resolve("good.tsv");
        Path bad = dir.resolve("bad.tsv");
        HistoryFile.writeOps(
                good, List.of(Recorded.put(0, 1, "k", "a", 0, 1), Recorded.get(1, 2, "k", "a", 2, 3)));
        HistoryFile.writeOps(
                bad, List.of(Recorded.put(0, 1, "k", "a", 0, 1), Recorded.get(1, 2, "k", Recorded.ABSENT, 2, 3)));

        assertEquals(0, Bench.execute(new String[] {"check", "--history=" + good}, out), output());
        assertTrue(output().contains("LINEARIZABLE"), output());
        assertEquals(1, Bench.execute(new String[] {"check", "--history=" + bad}, out), output());
        assertTrue(output().contains("NOT_LINEARIZABLE"), output());
    }

    @Test
    @DisplayName("an unknown command or a missing required flag prints usage and exits 2")
    void usage() {
        assertEquals(2, Bench.execute(new String[] {"frobnicate"}, out));
        assertTrue(output().contains("usage"), output());
        assertEquals(2, Bench.execute(new String[] {"run", "--out=" + dir}, out), "--cluster is required");
        assertTrue(output().contains("--cluster"), output());
    }

    @Test
    @DisplayName("run writes the history, the events and a summary that says what was measured")
    void runWritesItsFiles() throws IOException {
        String cluster = startCluster();
        Path results = dir.resolve("results");

        int code =
                Bench.execute(
                        new String[] {
                            "run",
                            "--cluster=" + cluster,
                            "--workers=4",
                            "--duration=2",
                            "--warmup=1",
                            "--mix=get:1,put:1",
                            "--read=linear",
                            "--read-from=all",
                            "--keys=16",
                            "--value-bytes=16",
                            "--check",
                            "--out=" + results
                        },
                        out);

        assertEquals(0, code, output());
        List<Recorded> ops = HistoryFile.readOps(results.resolve("history.tsv"));
        assertTrue(ops.size() > 50, "ops recorded: " + ops.size());
        assertTrue(Files.exists(results.resolve("events.tsv")));
        String summary = Files.readString(results.resolve("summary.txt"));
        assertTrue(summary.contains("PUT"), summary);
        assertTrue(summary.contains("p99"), summary);
        assertTrue(summary.contains("reads by node"), summary);
        assertTrue(summary.contains("verdict: LINEARIZABLE"), summary);
    }

    @Test
    @DisplayName("a checked run refuses a store that already holds keys, because the checker assumes it is empty")
    void checkedRunRefusesANonEmptyStore() throws IOException {
        String cluster = startCluster();
        String[] first = {"run", "--cluster=" + cluster, "--workers=2", "--duration=1", "--mix=put:1",
            "--keys=8", "--out=" + dir.resolve("first")};
        assertEquals(0, Bench.execute(first, out), output());

        String[] checked = {"run", "--cluster=" + cluster, "--workers=2", "--duration=1", "--mix=put:1",
            "--keys=8", "--check", "--out=" + dir.resolve("second")};
        int code = Bench.execute(checked, out);

        assertEquals(2, code, output());
        assertTrue(output().contains("empty"), output());
        assertTrue(Files.notExists(dir.resolve("second").resolve("history.tsv")),
                "nothing should have been run or recorded");
    }

    private String startCluster() throws IOException {
        List<String> members = new ArrayList<>();
        for (int id = 1; id <= 3; id++) {
            try (ServerSocket socket = new ServerSocket(0)) {
                members.add(id + "=127.0.0.1:" + socket.getLocalPort());
            }
        }
        String spec = String.join(",", members);
        java.util.Map<Long, String> cluster = new java.util.LinkedHashMap<>();
        for (String member : members) {
            String[] parts = member.split("=");
            cluster.put(Long.parseLong(parts[0]), parts[1]);
        }
        for (long id : cluster.keySet()) {
            nodes.add(
                    KeelNode.open(
                                    NodeOptions.of(id, cluster, dir.resolve("node-" + id))
                                            .withTick(Duration.ofMillis(20)))
                            .start());
        }
        return spec;
    }
}
