package io.keel.bench;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ShellFaultsTest {

    @TempDir Path dir;

    private static Map<Long, String> book() {
        Map<Long, String> book = new LinkedHashMap<>();
        book.put(1L, "10.0.0.1:9001");
        book.put(2L, "10.0.0.2:9001");
        book.put(3L, "10.0.0.3:9001");
        book.put(4L, "10.0.0.1:9004");
        return book;
    }

    @Test
    @DisplayName("templates are filled with the node's id, host, port and the other machines' hosts")
    void render() {
        String command =
                ShellFaults.render("ssh root@{host} keel-partition {peers} # {id} on {port}", 2, book());

        assertEquals("ssh root@10.0.0.2 keel-partition 10.0.0.1 10.0.0.3 # 2 on 9001", command);
    }

    @Test
    @DisplayName("peers are other machines: a node sharing this node's host is not listed")
    void peersAreOtherHosts() {
        assertEquals("10.0.0.2 10.0.0.3", ShellFaults.render("{peers}", 4, book()));
    }

    @Test
    @DisplayName("a node missing from the address book is refused rather than rendered as blank")
    void unknownNode() {
        assertThrows(IllegalArgumentException.class, () -> ShellFaults.render("{host}", 9, book()));
    }

    @Test
    @DisplayName("commands run through a shell and report their exit code")
    void runsCommands() throws Exception {
        Path marker = dir.resolve("killed");
        ShellFaults faults =
                new ShellFaults(
                        book(),
                        "touch " + marker + "-{id}",
                        "exit 3",
                        null,
                        null);

        assertEquals(0, faults.kill(2));
        assertTrue(Files.exists(dir.resolve("killed-2")));
        assertEquals(3, faults.start(2));
        assertEquals(0, faults.exec("true"));
    }

    @Test
    @DisplayName("a fault with no command configured is refused when it is used, not silently skipped")
    void missingTemplate() {
        ShellFaults faults = new ShellFaults(book(), "true", "true", null, null);

        IllegalStateException e = assertThrows(IllegalStateException.class, () -> faults.partition(1));
        assertTrue(e.getMessage().contains("--partition-cmd"), e.getMessage());
    }
}
