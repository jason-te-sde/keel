package io.keel.bench;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.keel.bench.Recorded.Kind;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class HistoryFileTest {

    @TempDir Path dir;

    @Test
    @DisplayName("operations survive a round trip, including unknown outcomes and empty fields")
    void operationsRoundTrip() throws IOException {
        List<Recorded> ops =
                List.of(
                        Recorded.get(0, 1, "k1", "w1-1", 10, 20),
                        Recorded.get(1, 2, "k2", Recorded.ABSENT, 11, 21),
                        Recorded.put(2, 1, "k1", "w1-2", 30, Recorded.UNKNOWN),
                        Recorded.cas(3, 3, "k1", Recorded.ABSENT, "w3-1", true, 40, 50),
                        Recorded.cas(4, 3, "k1", "w1-1", "w3-2", false, 41, 52));
        Path file = dir.resolve("history.tsv");

        HistoryFile.writeOps(file, ops);

        assertEquals(ops, HistoryFile.readOps(file));
    }

    @Test
    @DisplayName("events survive a round trip")
    void eventsRoundTrip() throws IOException {
        List<Event> events =
                List.of(
                        new Event(100, 180, Event.Type.KILL, 2, true, "kill -9"),
                        new Event(400, 400, Event.Type.LEADER, 3, true, "term=4"),
                        new Event(900, 950, Event.Type.START, 2, false, ""));
        Path file = dir.resolve("events.tsv");

        HistoryFile.writeEvents(file, events);

        assertEquals(events, HistoryFile.readEvents(file));
    }

    @Test
    @DisplayName("a malformed line names the line instead of being skipped")
    void malformedLine() throws IOException {
        Path file = dir.resolve("broken.tsv");
        Files.writeString(file, HistoryFile.OPS_HEADER + "\n0\t1\tk1\tGET\n");

        IllegalArgumentException e =
                assertThrows(IllegalArgumentException.class, () -> HistoryFile.readOps(file));
        assertEquals(true, e.getMessage().contains("line 2"), e.getMessage());
    }

    @Test
    @DisplayName("the recorded kinds are the three the workload issues")
    void kinds() {
        assertEquals(List.of(Kind.GET, Kind.PUT, Kind.CAS), List.of(Kind.values()));
    }
}
