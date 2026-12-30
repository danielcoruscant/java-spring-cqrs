package com.labcqrs.javaspringcqrs.command.application;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.List;

import org.junit.jupiter.api.Test;

import com.labcqrs.javaspringcqrs.command.application.dto.QuarantinePage;
import com.labcqrs.javaspringcqrs.command.application.exception.InvalidQuarantineQueryException;
import com.labcqrs.javaspringcqrs.command.application.port.out.QuarantineSource;
import com.labcqrs.javaspringcqrs.common.delivery.QuarantineSlice;
import com.labcqrs.javaspringcqrs.common.delivery.QuarantinedEvent;

class QuarantineQueryTest {
    private final QuarantineSource outbox = mock(QuarantineSource.class);
    private final QuarantineSource projection = mock(QuarantineSource.class);
    private final QuarantineQuery query = new QuarantineQuery(outbox, projection);

    @Test
    void appliesOneOffsetAndOneLimitAcrossStages() {
        var first = event("outbox", "3");
        var second = event("outbox", "2");
        var third = event("outbox", "1");
        var fourth = event("projection", "tp-query:0:3");
        var fifth = event("projection", "tp-query:0:2");
        when(outbox.fetch(null, 0, 2)).thenReturn(new QuarantineSlice(List.of(first, second), 3));
        when(outbox.fetch(null, 2, 2)).thenReturn(new QuarantineSlice(List.of(third), 3));
        when(outbox.fetch(null, 4, 2)).thenReturn(new QuarantineSlice(List.of(), 3));
        when(projection.fetch(null, 0, 0)).thenReturn(new QuarantineSlice(List.of(), 2));
        when(projection.fetch(null, 0, 1)).thenReturn(new QuarantineSlice(List.of(fourth), 2));
        when(projection.fetch(null, 1, 2)).thenReturn(new QuarantineSlice(List.of(fifth), 2));

        assertEquals(new QuarantinePage(List.of(first, second), 0, 2, 5, 3), query.list(null, null, 0, 2));
        assertEquals(new QuarantinePage(List.of(third, fourth), 1, 2, 5, 3), query.list(null, null, 1, 2));
        assertEquals(new QuarantinePage(List.of(fifth), 2, 2, 5, 3), query.list(null, null, 2, 2));
    }

    @Test
    void filtersBeforePagingAndSkipsUnusedSource() {
        when(projection.fetch(42, 20, 10)).thenReturn(new QuarantineSlice(List.of(), 1));
        var result = query.list("projection", 42, 2, 10);
        assertEquals(new QuarantinePage(List.of(), 2, 10, 1, 1), result);
        verifyNoInteractions(outbox);
    }

    @Test
    void rejectsInvalidPageAndFiltersBeforeFetchingData() {
        assertThrows(InvalidQuarantineQueryException.class, () -> query.list(null, null, -1, 2));
        assertThrows(InvalidQuarantineQueryException.class, () -> query.list(null, null, 1, 0));
        assertThrows(InvalidQuarantineQueryException.class, () -> query.list(null, null, 1, 101));
        assertThrows(InvalidQuarantineQueryException.class, () -> query.list(null, null, Integer.MAX_VALUE, 2));
        assertThrows(InvalidQuarantineQueryException.class, () -> query.list(null, -1, 0, 10));
        assertThrows(InvalidQuarantineQueryException.class, () -> query.list("unknown", null, 0, 10));
        verifyNoInteractions(outbox, projection);
    }

    private QuarantinedEvent event(String stage, String id) {
        return new QuarantinedEvent(stage, id, "42", 0, Instant.EPOCH, 5, "error");
    }
}
