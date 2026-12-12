package io.keel.bench;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.keel.bench.Schedule.Action;
import io.keel.bench.Schedule.Step;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class ScheduleTest {

    @Test
    @DisplayName("every action parses, with fractional seconds, comments and blank lines ignored")
    void parsesEveryAction() {
        Schedule schedule =
                Schedule.parse(
                        List.of(
                                "# leader failover",
                                "",
                                "10 kill leader",
                                "18 start last",
                                "20.5 partition leader",
                                "28.5 heal last",
                                "30 kill 2",
                                "40 remove 2",
                                "41 exec ssh root@10.0.0.2 rm -rf /var/lib/keel/2",
                                "42 start 4",
                                "43 add 4 10.0.0.2:9004",
                                "50 kill follower",
                                "55 kill any"));

        List<Step> steps = schedule.steps();
        assertEquals(11, steps.size());
        assertEquals(new Step(10_000, Action.KILL, "leader"), steps.get(0));
        assertEquals(new Step(20_500, Action.PARTITION, "leader"), steps.get(2));
        assertEquals(new Step(41_000, Action.EXEC, "ssh root@10.0.0.2 rm -rf /var/lib/keel/2"), steps.get(6));
        assertEquals(new Step(43_000, Action.ADD, "4 10.0.0.2:9004"), steps.get(8));
    }

    @Test
    @DisplayName("addresses of nodes the schedule adds are learned from the add lines")
    void addressesOfAddedNodes() {
        Schedule schedule = Schedule.parse(List.of("5 start 4", "6 add 4 10.0.0.2:9004"));

        assertEquals(Map.of(4L, "10.0.0.2:9004"), schedule.addedAddresses());
    }

    @Test
    @DisplayName("a bad line is refused with its line number, before any fault runs")
    void badLines() {
        IllegalArgumentException unknown =
                assertThrows(IllegalArgumentException.class, () -> Schedule.parse(List.of("1 kill leader", "2 reboot 3")));
        assertTrue(unknown.getMessage().contains("line 2"), unknown.getMessage());

        assertThrows(IllegalArgumentException.class, () -> Schedule.parse(List.of("soon kill leader")));
        assertThrows(IllegalArgumentException.class, () -> Schedule.parse(List.of("1 kill")));
        assertThrows(IllegalArgumentException.class, () -> Schedule.parse(List.of("1 kill everyone")));
        assertThrows(IllegalArgumentException.class, () -> Schedule.parse(List.of("1 add 4")));
        assertThrows(
                IllegalArgumentException.class,
                () -> Schedule.parse(List.of("5 kill leader", "4 start last")),
                "steps must be in time order, because they run in file order");
    }

    @Test
    @DisplayName("an empty schedule is valid and does nothing")
    void empty() {
        assertTrue(Schedule.parse(List.of()).steps().isEmpty());
    }
}
