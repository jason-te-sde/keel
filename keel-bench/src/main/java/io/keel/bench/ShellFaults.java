package io.keel.bench;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * Faults as shell commands, filled in from templates.
 *
 * <p>Placeholders: {@code {id}} the node, {@code {host}} and {@code {port}} its address, and
 * {@code {peers}} the hosts of every other machine in the address book, space separated. A node that
 * shares its host with this one is not a peer, because a partition by address cannot separate two
 * processes on one machine.
 *
 * <pre>
 *   --kill-cmd='ssh root@{host} systemctl kill -s KILL keel@{id}'
 *   --partition-cmd='ssh root@{host} keel-partition {peers}'
 * </pre>
 */
public final class ShellFaults implements Faults {

    private static final long COMMAND_TIMEOUT_SECONDS = 120;

    private final Map<Long, String> book;
    private final String kill;
    private final String start;
    private final String partition;
    private final String heal;

    /**
     * @param book every node that may be targeted, id to {@code host:port}
     * @param kill template for {@link #kill}, or null if the run never kills
     * @param start template for {@link #start}, or null
     * @param partition template for {@link #partition}, or null
     * @param heal template for {@link #heal}, or null
     */
    public ShellFaults(Map<Long, String> book, String kill, String start, String partition, String heal) {
        this.book = new ConcurrentHashMap<>(book);
        this.kill = kill;
        this.start = start;
        this.partition = partition;
        this.heal = heal;
    }

    /** Fills a template for {@code node}. */
    public static String render(String template, long node, Map<Long, String> book) {
        String address = book.get(node);
        if (address == null) {
            throw new IllegalArgumentException("node " + node + " is not in the address book " + book);
        }
        String host = hostOf(address);
        List<String> peers = new ArrayList<>();
        book.entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .map(e -> hostOf(e.getValue()))
                .filter(h -> !h.equals(host) && !peers.contains(h))
                .forEach(peers::add);
        return template.replace("{id}", Long.toString(node))
                .replace("{host}", host)
                .replace("{port}", address.substring(address.lastIndexOf(':') + 1))
                .replace("{peers}", String.join(" ", peers));
    }

    private static String hostOf(String address) {
        int colon = address.lastIndexOf(':');
        return colon < 0 ? address : address.substring(0, colon);
    }

    @Override
    public int kill(long node) {
        return run(required(kill, "--kill-cmd"), node);
    }

    @Override
    public int start(long node) {
        return run(required(start, "--start-cmd"), node);
    }

    @Override
    public int partition(long node) {
        return run(required(partition, "--partition-cmd"), node);
    }

    @Override
    public int heal(long node) {
        return run(required(heal, "--heal-cmd"), node);
    }

    @Override
    public int exec(String command) {
        return shell(command);
    }

    @Override
    public void learn(long node, String address) {
        book.put(node, address);
    }

    private static String required(String template, String flag) {
        if (template == null) {
            throw new IllegalStateException("the schedule needs " + flag + ", which was not given");
        }
        return template;
    }

    private int run(String template, long node) {
        return shell(render(template, node, book));
    }

    private static int shell(String command) {
        Process process;
        try {
            process =
                    new ProcessBuilder("/bin/sh", "-c", command)
                            .redirectOutput(ProcessBuilder.Redirect.INHERIT)
                            .redirectError(ProcessBuilder.Redirect.INHERIT)
                            .start();
        } catch (IOException e) {
            throw new IllegalStateException("could not run: " + command, e);
        }
        try {
            if (!process.waitFor(COMMAND_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                throw new IllegalStateException("no exit after " + COMMAND_TIMEOUT_SECONDS + "s: " + command);
            }
            return process.exitValue();
        } catch (InterruptedException e) {
            process.destroyForcibly();
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while running: " + command, e);
        }
    }
}
