package com.labcqrs.javaspringcqrs.query.consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.List;

import org.junit.jupiter.api.Test;

import com.labcqrs.javaspringcqrs.common.delivery.RetryPolicy;

class ProjectionWorkerTest {
    @Test
    void alreadyExhaustedBudgetRequiresManualAction() {
        var inbox = mock(ProjectionInbox.class);
        var consumer = mock(ProductConsumer.class);
        var worker = new ProjectionWorker(inbox, consumer,
                new RetryPolicy(5, 1000, 4000));
        var failed = new PendingProjection();
        failed.id = "tp-query:0:12";
        failed.productKey = "1";
        failed.attempts = 5;
        when(inbox.readyHeads(any())).thenReturn(List.of(failed.id));
        when(inbox.claim(eq(failed.id), any())).thenReturn(failed);

        worker.drain();

        assertNull(failed.nextAttemptAt);
        assertNotNull(failed.deadLetteredAt);
        verify(inbox).release(failed);
        verifyNoInteractions(consumer);
    }

    @Test
    void storesFinalFailureAndSkipsAnotherWorkersClaim() {
        var inbox = mock(ProjectionInbox.class);
        var consumer = mock(ProductConsumer.class);
        var worker = new ProjectionWorker(inbox, consumer,
                new RetryPolicy(3, 1000, 4000));
        var failed = new PendingProjection();
        failed.id = "tp-query:0:11";
        failed.productKey = "1";
        failed.message = "{broken";
        failed.attempts = 1;
        when(inbox.readyHeads(any())).thenReturn(List.of("claimed", failed.id));
        when(inbox.claim(eq(failed.id), any())).thenReturn(failed);
        org.mockito.Mockito.doThrow(new IllegalArgumentException("invalid"))
                .when(consumer).processProductMessage("1", failed.message);

        var before = Instant.now();
        worker.drain();
        assertEquals(2, failed.attempts);
        assertNull(failed.deadLetteredAt);
        assertTrue(!failed.nextAttemptAt.isBefore(before.plusSeconds(1)));
        assertTrue(!failed.nextAttemptAt.isAfter(Instant.now().plusSeconds(2)));

        worker.drain();
        assertNotNull(failed.deadLetteredAt);
        assertNull(failed.nextAttemptAt);
        verify(inbox, times(2)).release(failed);
        assertEquals(3, failed.attempts);
        assertEquals("java.lang.IllegalArgumentException", failed.lastError);
    }
}
