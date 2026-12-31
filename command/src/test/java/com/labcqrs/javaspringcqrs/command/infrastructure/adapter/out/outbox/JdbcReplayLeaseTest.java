package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.dao.DataAccessResourceFailureException;

import com.labcqrs.javaspringcqrs.command.application.BatchReplayHandler;
import com.labcqrs.javaspringcqrs.command.application.exception.ReplayUnavailableException;
import com.labcqrs.javaspringcqrs.command.application.port.out.ReplayOutbox;
import com.labcqrs.javaspringcqrs.command.application.port.out.ReplayProjection;
import com.labcqrs.javaspringcqrs.common.delivery.QuarantineSlice;
import com.labcqrs.javaspringcqrs.common.delivery.ReplayRequest;

class JdbcReplayLeaseTest {
    private final JdbcReplayReservations store = mock(JdbcReplayReservations.class);

    @ParameterizedTest
    @ValueSource(ints = { -1, 0, 90, 91 })
    void rejectsUnsafeHeartbeat(int seconds) {
        assertThrows(IllegalArgumentException.class, () ->
                new ReplayLeaseProperties(Duration.ofSeconds(90), Duration.ofSeconds(seconds)));
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void missingRowOrUnavailableDatabaseStopsBeforeNextPage(boolean unavailable) {
        var renewed = new CountDownLatch(1);
        var outbox = mock(ReplayOutbox.class);
        var projection = mock(ReplayProjection.class);
        var page = IntStream.rangeClosed(1, QuarantineSlice.MAX_SIZE)
                .mapToObj(i -> new ReplayRequest("outbox", String.valueOf(i), "42", 0L)).toList();
        when(outbox.candidates(42, null)).thenReturn(page);
        when(store.reserve(anyString(), eq(page))).thenReturn(page);
        when(store.owns(anyString(), eq(page.size()))).thenReturn(true);
        when(store.renew(anyString(), eq(page.size()))).thenAnswer(call -> {
            renewed.countDown();
            if (unavailable) {
                throw new DataAccessResourceFailureException("MySQL offline");
            }
            return false;
        });
        when(outbox.requeueBatch(page)).thenAnswer(call -> {
            assertTrue(renewed.await(5, TimeUnit.SECONDS));
            return page.size();
        });

        var handler = new BatchReplayHandler(() -> new JdbcReplayLease(store, Duration.ofMillis(10)), outbox, projection);
        assertThrows(ReplayUnavailableException.class, () -> handler.execute(42, null));
        verify(outbox).requeueBatch(page);
        verify(outbox, never()).candidates(eq(42), anyString());
        verifyNoInteractions(projection);
        verify(store).release(anyString());
    }

    @Test
    void lostOwnershipPreventsDispatchEvenBeforeFirstHeartbeat() {
        var outbox = mock(ReplayOutbox.class);
        var page = List.of(new ReplayRequest("outbox", "1", "42", 0L));
        when(outbox.candidates(42, null)).thenReturn(page);
        when(store.reserve(anyString(), eq(page))).thenReturn(page);
        when(store.owns(anyString(), eq(1))).thenReturn(false);
        var lease = new JdbcReplayLease(store, Duration.ofSeconds(30));
        var handler = new BatchReplayHandler(() -> lease, outbox, mock());
        assertThrows(ReplayUnavailableException.class, () -> handler.execute(42, "outbox"));
        verify(outbox, never()).requeueBatch(page);
        verify(store).release(anyString());
        assertThrows(IllegalStateException.class, lease::checkOwnership);
    }

    @Test
    void noHeartbeatForSkippedPage() {
        var page = List.of(new ReplayRequest("outbox", "1", "42", 0L));
        when(store.reserve(anyString(), eq(page))).thenReturn(List.of());
        try (var lease = new JdbcReplayLease(store, Duration.ofMillis(10))) {
            assertEquals(List.of(), lease.reserve(page));
        }
        verify(store, never()).renew(anyString(), eq(0));
        verify(store).release(anyString());
    }
}
