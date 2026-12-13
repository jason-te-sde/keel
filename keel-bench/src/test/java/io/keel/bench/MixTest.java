package io.keel.bench;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.keel.bench.Recorded.Kind;
import java.util.EnumMap;
import java.util.Map;
import java.util.Random;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class MixTest {

    @Test
    @DisplayName("operations are drawn in proportion to their weights")
    void proportions() {
        Mix mix = Mix.parse("get:5,put:4,cas:1");
        Random random = new Random(42);
        Map<Kind, Integer> counts = new EnumMap<>(Kind.class);
        for (int i = 0; i < 100_000; i++) {
            counts.merge(mix.next(random), 1, Integer::sum);
        }

        assertEquals(50_000, counts.get(Kind.GET), 1_000);
        assertEquals(40_000, counts.get(Kind.PUT), 1_000);
        assertEquals(10_000, counts.get(Kind.CAS), 1_000);
    }

    @Test
    @DisplayName("a single kind is all that is ever drawn")
    void single() {
        Mix mix = Mix.parse("put:1");
        Random random = new Random(1);
        for (int i = 0; i < 1_000; i++) {
            assertEquals(Kind.PUT, mix.next(random));
        }
        assertTrue(mix.writes(), "a put-only mix writes");
        assertFalse(Mix.parse("get:1").writes(), "a get-only mix does not");
    }

    @Test
    @DisplayName("an unknown kind or a weight that is not positive is refused")
    void refused() {
        assertThrows(IllegalArgumentException.class, () -> Mix.parse("delete:1"));
        assertThrows(IllegalArgumentException.class, () -> Mix.parse("get:0"));
        assertThrows(IllegalArgumentException.class, () -> Mix.parse("get"));
        assertThrows(IllegalArgumentException.class, () -> Mix.parse(""));
    }
}
