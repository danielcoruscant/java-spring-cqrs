package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.transaction.support.TransactionTemplate;

import com.labcqrs.javaspringcqrs.common.delivery.RetryPolicy;

import tools.jackson.databind.ObjectMapper;

class OutboxPublisherTest {
    private final TransactionTemplate transactions = mock();

    private OutboxPublisher publisher(int batchSize) {
        return new OutboxPublisher(mock(), transactions, mock(), new ObjectMapper(),
                new RetryPolicy(5, 1000, 30000), mock(), batchSize);
    }

    @ParameterizedTest
    @ValueSource(ints = { 0, -1 })
    void rejectsInvalidBatchSize(int batchSize) {
        var error = assertThrows(IllegalArgumentException.class, () -> publisher(batchSize));
        assertTrue(error.getMessage().contains("outbox.batch-size"));
    }

    @Test
    void limitsTransactionsEvenWhenMoreEventsAreReady() {
        when(transactions.execute(any())).thenReturn(true);
        publisher(3).publishPending();
        verify(transactions, times(3)).execute(any());
    }

    @Test
    void stopsAsSoonAsNoEventIsReady() {
        when(transactions.execute(any())).thenReturn(true, false);
        publisher(3).publishPending();
        verify(transactions, times(2)).execute(any());
    }
}
