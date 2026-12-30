package com.labcqrs.javaspringcqrs.common.delivery;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Random;

import org.junit.jupiter.api.Test;

class RetryPolicyTest {
    @Test
    void doublesUntilCappedAndNeverOverflows() {
        var policy = new RetryPolicy(5, 1000, 30000);
        assertJitter(policy, 1, 1000);
        assertJitter(policy, 2, 2000);
        assertJitter(policy, 3, 4000);
        assertJitter(policy, 4, 8000);
        assertJitter(policy, 6, 30000);
        assertJitter(policy, Integer.MAX_VALUE, 30000);
        assertJitter(new RetryPolicy(1, Long.MAX_VALUE - 1, Long.MAX_VALUE), 2, Long.MAX_VALUE);
        assertJitter(new RetryPolicy(1, 3, 3), 1, 3);
        assertEquals(1, new RetryPolicy(1, 1, 1).delayMs(Integer.MAX_VALUE));
    }

    private void assertJitter(RetryPolicy policy, int failures, long ceiling) {
        var random = new Random(42);
        long first = policy.delayMs(failures, random);
        boolean varied = false;
        for (int i = 0; i < 100; i++) {
            long delay = policy.delayMs(failures, random);
            assertTrue(delay >= ceiling - ceiling / 2 && delay <= ceiling);
            varied |= delay != first;
        }
        assertTrue(varied);
    }

    @Test
    void rejectsInconsistentLimits() {
        assertThrows(IllegalArgumentException.class, () -> new RetryPolicy(0, 1, 2));
        assertThrows(IllegalArgumentException.class, () -> new RetryPolicy(2, 1, 2, 0));
        assertThrows(IllegalArgumentException.class, () -> new RetryPolicy(2, 1, 2, -1));
        assertThrows(IllegalArgumentException.class, () -> new RetryPolicy(1, 0, 2));
        assertThrows(IllegalArgumentException.class, () -> new RetryPolicy(1, 3, 2));
    }
}
