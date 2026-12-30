package com.labcqrs.javaspringcqrs.query.consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;

import com.labcqrs.javaspringcqrs.common.delivery.DeadLetter;
import com.labcqrs.javaspringcqrs.common.delivery.RetryPolicy;

import tools.jackson.databind.json.JsonMapper;

class ProjectionWorkerTest {
    @Test
    @SuppressWarnings("unchecked")
    void alreadyExhaustedDltBudgetRequiresManualActionWithoutAnotherSend() {
        var inbox = mock(ProjectionInbox.class);
        var consumer = mock(ProductConsumer.class);
        KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        var worker = new ProjectionWorker(inbox, consumer, kafka, JsonMapper.builder().build(),
                new RetryPolicy(5, 1000, 4000, 2));
        var failed = new PendingProjection();
        failed.id = "tp-query:0:12";
        failed.productKey = "1";
        failed.attempts = 5;
        failed.dltFailures = 3;
        when(inbox.readyHeads(any())).thenReturn(List.of(failed.id));
        when(inbox.claim(eq(failed.id), any())).thenReturn(failed);

        worker.drain();

        assertEquals(3, failed.pendingDlt.failures());
        assertNull(failed.nextAttemptAt);
        assertNull(failed.deadLetteredAt);
        verify(inbox).release(failed);
        verifyNoInteractions(consumer, kafka);
    }

    @Test
    @SuppressWarnings("unchecked")
    void retriesOnlyDltUntilAcknowledgedAndSkipsAnotherWorkersClaim() {
        var inbox = mock(ProjectionInbox.class);
        var consumer = mock(ProductConsumer.class);
        KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        var worker = new ProjectionWorker(inbox, consumer, kafka, JsonMapper.builder().build(),
                new RetryPolicy(3, 1000, 4000));
        var failed = new PendingProjection();
        failed.id = "tp-query:0:11";
        failed.productKey = "1";
        failed.message = "{broken";
        failed.attempts = 3;
        when(inbox.readyHeads(any())).thenReturn(List.of("claimed", failed.id));
        when(inbox.claim(eq(failed.id), any())).thenReturn(failed);
        when(kafka.send(eq(DeadLetter.TOPIC), eq("1"), anyString()))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("unavailable")))
                .thenReturn(CompletableFuture.completedFuture(null));

        var before = Instant.now();
        worker.drain();
        assertEquals(1, failed.dltFailures);
        assertEquals(3, failed.attempts);
        assertNull(failed.deadLetteredAt);
        assertTrue(!failed.nextAttemptAt.isBefore(before.plusMillis(500)));
        assertTrue(!failed.nextAttemptAt.isAfter(Instant.now().plusSeconds(1)));

        worker.drain();
        assertNotNull(failed.deadLetteredAt);
        assertNull(failed.nextAttemptAt);
        verify(inbox, times(2)).release(failed);
        verifyNoInteractions(consumer);
    }
}
