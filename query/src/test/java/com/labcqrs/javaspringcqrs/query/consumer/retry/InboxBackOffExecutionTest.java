package com.labcqrs.javaspringcqrs.query.consumer.retry;

import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import com.labcqrs.javaspringcqrs.common.delivery.RetryPolicy;

class InboxBackOffExecutionTest {
    @Test
    void countsFailuresPerDeliveryAndKeepsRetryingUntilStorageRecovers() {
        var retry = new RetryPolicy(1, 100, 400);
        var first = new InboxBackOffExecution(retry);
        var second = new InboxBackOffExecution(retry);

        assertDelay(first.nextBackOff(), 50, 100);
        assertDelay(first.nextBackOff(), 100, 200);
        assertDelay(first.nextBackOff(), 200, 400);
        assertDelay(second.nextBackOff(), 50, 100);
        assertDelay(first.nextBackOff(), 200, 400);
    }

    private void assertDelay(long delay, long min, long max) {
        assertTrue(delay >= min && delay <= max);
    }
}
