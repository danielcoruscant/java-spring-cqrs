package com.labcqrs.javaspringcqrs.common.delivery;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

class RetryPolicyTest {
    @Test
    void doublesUntilCappedAndNeverOverflows() {
        var policy = new RetryPolicy(5, 1000, 30000);
        assertEquals(1000, policy.delayMs(1));
        assertEquals(2000, policy.delayMs(2));
        assertEquals(4000, policy.delayMs(3));
        assertEquals(8000, policy.delayMs(4));
        assertEquals(30000, policy.delayMs(6));
        assertEquals(30000, policy.delayMs(Integer.MAX_VALUE));
        assertEquals(Long.MAX_VALUE, new RetryPolicy(1, Long.MAX_VALUE - 1, Long.MAX_VALUE).delayMs(2));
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
