package io.keel.bench;

import io.keel.bench.Recorded.Kind;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Random;

/**
 * Which operations a worker issues, and in what proportion.
 *
 * <p>Written {@code get:5,put:4,cas:1}. Each worker draws from its own seeded {@link Random}, so a run's
 * sequence of choices is a function of the seed, even though the cluster's answers are not.
 */
public final class Mix {

    private final Kind[] kinds;
    private final int[] cumulative;
    private final String spec;

    private Mix(Kind[] kinds, int[] cumulative, String spec) {
        this.kinds = kinds;
        this.cumulative = cumulative;
        this.spec = spec;
    }

    /** Parses {@code kind:weight,...}, where kind is get, put or cas and every weight is positive. */
    public static Mix parse(String spec) {
        if (spec == null || spec.isBlank()) {
            throw new IllegalArgumentException("a mix needs at least one kind, such as put:1");
        }
        List<Kind> kinds = new ArrayList<>();
        List<Integer> weights = new ArrayList<>();
        for (String part : spec.split(",")) {
            String[] pair = part.trim().split(":");
            if (pair.length != 2) {
                throw new IllegalArgumentException("mix entry '" + part + "' should look like get:5");
            }
            Kind kind;
            try {
                kind = Kind.valueOf(pair[0].trim().toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("unknown operation '" + pair[0] + "'; use get, put or cas", e);
            }
            int weight;
            try {
                weight = Integer.parseInt(pair[1].trim());
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("weight '" + pair[1] + "' is not a number", e);
            }
            if (weight <= 0) {
                throw new IllegalArgumentException("weight of " + kind + " must be positive, got " + weight);
            }
            kinds.add(kind);
            weights.add(weight);
        }
        int[] cumulative = new int[weights.size()];
        int total = 0;
        for (int i = 0; i < weights.size(); i++) {
            total += weights.get(i);
            cumulative[i] = total;
        }
        return new Mix(kinds.toArray(Kind[]::new), cumulative, spec);
    }

    /** Draws the next operation. */
    public Kind next(Random random) {
        int draw = random.nextInt(cumulative[cumulative.length - 1]);
        for (int i = 0; i < cumulative.length; i++) {
            if (draw < cumulative[i]) {
                return kinds[i];
            }
        }
        throw new AssertionError("draw " + draw + " fell outside " + spec);
    }

    /** True when the mix issues any write, which decides whether reads need keys written first. */
    public boolean writes() {
        for (Kind kind : kinds) {
            if (kind != Kind.GET) {
                return true;
            }
        }
        return false;
    }

    @Override
    public String toString() {
        return spec;
    }
}
