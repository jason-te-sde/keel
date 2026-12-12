package io.keel.bench;

import java.util.Objects;

/**
 * Something that happened to the cluster during a run, on the same clock as the operations.
 *
 * @param started when it began: a command was issued, or a status poll was sent
 * @param finished when it ended: the command returned, or the poll was answered
 * @param type what happened
 * @param node the node it happened to
 * @param leader for a fault, whether the node was the leader when it was chosen; for
 *     {@link Type#LEADER}, always true
 * @param detail free text for a person reading the log: the command's exit code, the term
 */
public record Event(long started, long finished, Type type, long node, boolean leader, String detail) {

    /** The kinds of event a run records. */
    public enum Type {
        /** A node's process was killed. */
        KILL,
        /** A node's process was started. */
        START,
        /** A node was cut off from the other nodes. */
        PARTITION,
        /** A partition was removed. */
        HEAL,
        /** A voter was added. */
        ADD,
        /** A voter was removed. */
        REMOVE,
        /** An arbitrary command from the schedule. */
        EXEC,
        /** A status poll found this node reporting itself leader for the first time in a term. */
        LEADER,
        /** A newly added node's applied index reached the leader's commit index at the time it was added. */
        CAUGHT_UP
    }

    /** Validates the fields a reader of the event log relies on. */
    public Event {
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(detail, "detail");
        if (finished < started) {
            throw new IllegalArgumentException(type + " on node " + node + " finished before it started");
        }
    }
}
