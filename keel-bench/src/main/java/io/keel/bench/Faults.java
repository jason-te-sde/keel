package io.keel.bench;

/**
 * How a run does things to nodes.
 *
 * <p>An interface so the run engine is the same against real machines, where each fault is a shell
 * command, and against in-process nodes in tests, where a kill closes a node. Every method returns
 * the command's exit code, which is recorded with the event rather than interpreted: a kill that
 * finds nothing to kill is a fact about the run, not a reason to stop it.
 */
public interface Faults {

    /** Kills a node's process without letting it shut down. */
    int kill(long node);

    /** Starts a node's process from its data directory. */
    int start(long node);

    /** Cuts a node off from every other node, leaving the client's connections alone. */
    int partition(long node);

    /** Undoes {@link #partition}. */
    int heal(long node);

    /** Runs a command from the schedule. */
    int exec(String command);

    /** Learns where a node that the schedule will add lives, before it is started. */
    default void learn(long node, String address) {}
}
