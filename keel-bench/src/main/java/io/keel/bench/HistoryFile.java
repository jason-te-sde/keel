package io.keel.bench;

import io.keel.bench.Recorded.Kind;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

/**
 * Reads and writes a run's operations and events as tab-separated text.
 *
 * <p>Plain text so a history copied off a machine can be read with {@code grep} and {@code awk} as
 * well as rechecked by {@code keel-bench check}. Generated keys and values contain no tabs or line
 * breaks, and an empty field is written as {@code -} so every line has the same number of columns.
 */
public final class HistoryFile {

    /** First line of an operations file. */
    public static final String OPS_HEADER =
            "id\tworker\tkey\tkind\targument\texpected\tresult\tinvoked_ns\tcompleted_ns";

    /** First line of an events file. */
    public static final String EVENTS_HEADER = "started_ns\tfinished_ns\ttype\tnode\tleader\tdetail";

    private static final String EMPTY = "-";

    private HistoryFile() {}

    /** Writes {@code ops} to {@code file}, replacing it. */
    public static void writeOps(Path file, List<Recorded> ops) throws IOException {
        try (BufferedWriter out = Files.newBufferedWriter(file, StandardCharsets.UTF_8)) {
            out.write(OPS_HEADER);
            out.newLine();
            for (Recorded op : ops) {
                out.write(
                        String.join(
                                "\t",
                                Integer.toString(op.id()),
                                Integer.toString(op.worker()),
                                field(op.key()),
                                op.kind().name(),
                                field(op.argument()),
                                field(op.expected()),
                                field(op.result()),
                                Long.toString(op.invoked()),
                                Long.toString(op.completed())));
                out.newLine();
            }
        }
    }

    /** Reads a file written by {@link #writeOps}. */
    public static List<Recorded> readOps(Path file) throws IOException {
        return read(
                file,
                9,
                f ->
                        new Recorded(
                                Integer.parseInt(f[0]),
                                Integer.parseInt(f[1]),
                                unfield(f[2]),
                                Kind.valueOf(f[3]),
                                unfield(f[4]),
                                unfield(f[5]),
                                unfield(f[6]),
                                Long.parseLong(f[7]),
                                Long.parseLong(f[8])));
    }

    /** Writes {@code events} to {@code file}, replacing it. */
    public static void writeEvents(Path file, List<Event> events) throws IOException {
        try (BufferedWriter out = Files.newBufferedWriter(file, StandardCharsets.UTF_8)) {
            out.write(EVENTS_HEADER);
            out.newLine();
            for (Event event : events) {
                out.write(
                        String.join(
                                "\t",
                                Long.toString(event.started()),
                                Long.toString(event.finished()),
                                event.type().name(),
                                Long.toString(event.node()),
                                Boolean.toString(event.leader()),
                                field(event.detail().replace('\t', ' ').replace('\n', ' '))));
                out.newLine();
            }
        }
    }

    /** Reads a file written by {@link #writeEvents}. */
    public static List<Event> readEvents(Path file) throws IOException {
        return read(
                file,
                6,
                f ->
                        new Event(
                                Long.parseLong(f[0]),
                                Long.parseLong(f[1]),
                                Event.Type.valueOf(f[2]),
                                Long.parseLong(f[3]),
                                Boolean.parseBoolean(f[4]),
                                unfield(f[5])));
    }

    private static <T> List<T> read(Path file, int columns, Function<String[], T> parse) throws IOException {
        List<String> lines = Files.readAllLines(file, StandardCharsets.UTF_8);
        List<T> out = new ArrayList<>(Math.max(lines.size() - 1, 0));
        for (int i = 1; i < lines.size(); i++) {
            String line = lines.get(i);
            if (line.isEmpty()) {
                continue;
            }
            String[] fields = line.split("\t", -1);
            if (fields.length != columns) {
                throw new IllegalArgumentException(
                        file + " line " + (i + 1) + ": expected " + columns + " columns, found " + fields.length);
            }
            try {
                out.add(parse.apply(fields));
            } catch (RuntimeException e) {
                throw new IllegalArgumentException(file + " line " + (i + 1) + ": " + e.getMessage(), e);
            }
        }
        return out;
    }

    private static String field(String value) {
        return value.isEmpty() ? EMPTY : value;
    }

    private static String unfield(String value) {
        return EMPTY.equals(value) ? "" : value;
    }
}
