package io.keel.bench;

import com.google.protobuf.ByteString;
import io.keel.testkit.linz.KvModel;
import io.keel.testkit.linz.Linearizability;
import io.keel.testkit.linz.Op;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Turns a recorded history into the checker's terms and runs the checker on it.
 *
 * <p>Two translation rules carry the weight, and both are about not lying to the checker:
 *
 * <ul>
 *   <li>A read that failed is dropped. It returned nothing, so it constrains nothing, and feeding it
 *       in as "unknown" would only make the search larger.
 *   <li>A write that threw keeps an unknown outcome. It may have committed before the client gave up,
 *       so it is tried both applied and never applied. Recording it as failed would let a correct
 *       store be rejected, and recording it as applied would let a broken one through.
 * </ul>
 */
public final class HistoryCheck {

    /**
     * Stack for the search, which recurses once per operation placed in a key's history. A few
     * minutes of load puts tens of thousands of operations on one key, far past a default thread stack.
     */
    private static final long SEARCH_STACK_BYTES = 1L << 30;

    private HistoryCheck() {}

    /** What the checker concluded. */
    public enum Outcome {
        /** Some sequential order of the operations explains every response. */
        LINEARIZABLE,
        /** No sequential order does; {@link Verdict#detail()} holds the counterexample. */
        NOT_LINEARIZABLE,
        /** The search ran out of budget. This is not evidence either way. */
        NOT_CHECKED
    }

    /**
     * The checker's answer and what it was asked.
     *
     * @param outcome the conclusion
     * @param detail the counterexample, the reason it was not checked, or {@code linearizable}
     * @param operations operations handed to the checker, after dropping failed reads
     * @param droppedReads reads removed because their outcome was unknown
     * @param unknownWrites writes and compare-and-swaps of unknown outcome, tried both ways
     * @param statesExplored the search's own measure of how much work it did
     */
    public record Verdict(
            Outcome outcome, String detail, int operations, int droppedReads, int unknownWrites, long statesExplored) {}

    /** Checks {@code history} against the key-value model, one key at a time. */
    public static Verdict check(List<Recorded> history) {
        return check(history, SEARCH_STACK_BYTES);
    }

    /** As {@link #check(List)}, with the search thread's stack size given. */
    static Verdict check(List<Recorded> history, long stackBytes) {
        List<Op<KvModel.In, KvModel.Out>> ops = new ArrayList<>(history.size());
        int dropped = 0;
        int unknown = 0;
        for (Recorded op : history) {
            if (op.kind() == Recorded.Kind.GET && !op.outcomeKnown()) {
                dropped++;
                continue;
            }
            if (!op.outcomeKnown()) {
                unknown++;
            }
            ops.add(toOp(op));
        }

        AtomicReference<Linearizability.Result> result = new AtomicReference<>();
        AtomicReference<RuntimeException> failure = new AtomicReference<>();
        AtomicReference<StackOverflowError> overflow = new AtomicReference<>();
        Thread search =
                new Thread(
                        null,
                        () -> {
                            try {
                                result.set(Linearizability.check(new KvModel(), ops));
                            } catch (RuntimeException e) {
                                failure.set(e);
                            } catch (StackOverflowError e) {
                                overflow.set(e);
                            }
                        },
                        "linearizability-check",
                        stackBytes);
        search.start();
        try {
            search.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while checking", e);
        }

        if (overflow.get() != null) {
            return new Verdict(
                    Outcome.NOT_CHECKED,
                    "the search overflowed a stack of " + stackBytes + " bytes",
                    ops.size(),
                    dropped,
                    unknown,
                    0);
        }
        if (failure.get() instanceof IllegalStateException budget) {
            return new Verdict(Outcome.NOT_CHECKED, budget.getMessage(), ops.size(), dropped, unknown, 0);
        }
        if (failure.get() != null) {
            throw failure.get();
        }
        Linearizability.Result r = result.get();
        return new Verdict(
                r.linearizable() ? Outcome.LINEARIZABLE : Outcome.NOT_LINEARIZABLE,
                r.detail(),
                ops.size(),
                dropped,
                unknown,
                r.statesExplored());
    }

    private static Op<KvModel.In, KvModel.Out> toOp(Recorded op) {
        long completed = op.outcomeKnown() ? op.completed() : Op.UNKNOWN;
        return switch (op.kind()) {
            case GET ->
                    new Op<>(
                            op.id(),
                            op.key(),
                            new KvModel.In.Get(),
                            new KvModel.Out.Value(value(op.result())),
                            op.invoked(),
                            completed);
            case PUT ->
                    new Op<>(
                            op.id(),
                            op.key(),
                            new KvModel.In.Put(bytes(op.argument())),
                            new KvModel.Out.Ok(),
                            op.invoked(),
                            completed);
            case CAS -> {
                boolean expectAbsent = Recorded.ABSENT.equals(op.expected());
                yield new Op<>(
                        op.id(),
                        op.key(),
                        new KvModel.In.Cas(
                                expectAbsent ? ByteString.EMPTY : bytes(op.expected()),
                                expectAbsent,
                                bytes(op.argument())),
                        new KvModel.Out.Applied("applied".equals(op.result())),
                        op.invoked(),
                        completed);
            }
        };
    }

    private static Optional<ByteString> value(String result) {
        return Recorded.ABSENT.equals(result) ? Optional.empty() : Optional.of(bytes(result));
    }

    private static ByteString bytes(String s) {
        return ByteString.copyFromUtf8(s);
    }
}
