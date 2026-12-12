package io.keel.bench;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Faults and membership changes to apply during a run, one per line, in time order.
 *
 * <pre>
 *   # seconds  action     argument
 *   10         kill       leader
 *   18         start      last
 *   20         partition  leader
 *   28         heal       last
 *   40         remove     2
 *   41         exec       ssh root@10.0.0.2 rm -rf /var/lib/keel/2
 *   42         start      4
 *   43         add        4 10.0.0.2:9004
 * </pre>
 *
 * <p>A target is {@code leader}, {@code follower} (a random one), {@code any} (a random live voter),
 * {@code last} (the node the previous fault chose) or a node id. Who is leading is decided when the
 * line runs, not when the file is written, which is what lets one schedule kill whoever leads.
 *
 * <p>The whole file is validated before the run starts, so a typo cannot surface as a fault that
 * silently never happened halfway through a measurement.
 */
public final class Schedule {

    /** What a line does. */
    public enum Action {
        /** Kill a node's process. */
        KILL,
        /** Start a node's process. */
        START,
        /** Cut a node off from the other nodes. */
        PARTITION,
        /** Remove a partition. */
        HEAL,
        /** Remove a voter. */
        REMOVE,
        /** Add a voter: {@code <id> <host:port>}. */
        ADD,
        /** Run a command. */
        EXEC
    }

    /**
     * One line.
     *
     * @param atMillis when to run it, from the start of the run
     * @param action what to do
     * @param argument the target, the id and address for {@link Action#ADD}, or the command for
     *     {@link Action#EXEC}
     */
    public record Step(long atMillis, Action action, String argument) {}

    private static final Set<String> SELECTORS = Set.of("leader", "follower", "any", "last");

    private final List<Step> steps;
    private final Map<Long, String> added;

    private Schedule(List<Step> steps, Map<Long, String> added) {
        this.steps = List.copyOf(steps);
        this.added = Map.copyOf(added);
    }

    /** A schedule that does nothing. */
    public static Schedule none() {
        return new Schedule(List.of(), Map.of());
    }

    /** Reads and validates a schedule file. */
    public static Schedule read(Path file) throws IOException {
        return parse(Files.readAllLines(file, StandardCharsets.UTF_8));
    }

    /** Validates and parses schedule lines. */
    public static Schedule parse(List<String> lines) {
        List<Step> steps = new ArrayList<>();
        Map<Long, String> added = new LinkedHashMap<>();
        long previous = 0;
        for (int i = 0; i < lines.size(); i++) {
            String line = lines.get(i).strip();
            if (line.isEmpty() || line.startsWith("#")) {
                continue;
            }
            try {
                Step step = parseLine(line);
                if (step.atMillis() < previous) {
                    throw new IllegalArgumentException("steps must be in time order");
                }
                previous = step.atMillis();
                if (step.action() == Action.ADD) {
                    String[] parts = step.argument().split("\\s+");
                    added.put(Long.parseLong(parts[0]), parts[1]);
                }
                steps.add(step);
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("schedule line " + (i + 1) + " '" + line + "': " + e.getMessage(), e);
            }
        }
        return new Schedule(steps, added);
    }

    private static Step parseLine(String line) {
        String[] parts = line.split("\\s+", 3);
        if (parts.length < 3) {
            throw new IllegalArgumentException("expected '<seconds> <action> <argument>'");
        }
        long atMillis;
        try {
            atMillis = Math.round(Double.parseDouble(parts[0]) * 1000);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("'" + parts[0] + "' is not a number of seconds", e);
        }
        if (atMillis < 0) {
            throw new IllegalArgumentException("time cannot be negative");
        }
        Action action;
        try {
            action = Action.valueOf(parts[1].toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("unknown action '" + parts[1] + "'", e);
        }
        String argument = parts[2].strip();
        switch (action) {
            case EXEC -> {}
            case ADD -> {
                String[] add = argument.split("\\s+");
                if (add.length != 2 || !isId(add[0]) || !add[1].contains(":")) {
                    throw new IllegalArgumentException("add needs '<id> <host:port>'");
                }
            }
            default -> {
                if (!SELECTORS.contains(argument) && !isId(argument)) {
                    throw new IllegalArgumentException(
                            "target '" + argument + "' is not leader, follower, any, last or a node id");
                }
            }
        }
        return new Step(atMillis, action, argument);
    }

    private static boolean isId(String s) {
        try {
            return Long.parseLong(s) > 0;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    /** The steps, in the order they run. */
    public List<Step> steps() {
        return steps;
    }

    /** Addresses of nodes the schedule adds, so they can be started and reached before they join. */
    public Map<Long, String> addedAddresses() {
        return added;
    }
}
