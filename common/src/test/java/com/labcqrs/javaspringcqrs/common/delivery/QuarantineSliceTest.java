package com.labcqrs.javaspringcqrs.common.delivery;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.time.Instant;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import tools.jackson.databind.json.JsonMapper;

class QuarantineSliceTest {
    @Test
    void pendingDltIdentifiesTheFailedStageAndKeepsTheReplayContract() {
        var mapper = JsonMapper.builder().build();
        var pending = new QuarantinedEvent.PendingDlt(Instant.EPOCH, 4, "TimeoutException");
        var event = new QuarantinedEvent("projection", "tp-query:0:3", "42", 1, null, 5, "InvalidRating", pending);
        var json = mapper.writeValueAsString(event);
        assertEquals(event, mapper.readValue(json, QuarantinedEvent.class));
        assertEquals(new ReplayRequest("projection", "tp-query:0:3", "42", 1L),
                mapper.readValue(json, ReplayRequest.class));
    }

    @ParameterizedTest
    @CsvSource({ "outbox,87", "projection,tp-query:1:42" })
    void listingRetainsExactReplayIdentityWithoutPayload(String stage, String sourceId) {
        var mapper = JsonMapper.builder().build();
        var event = new QuarantinedEvent(stage, sourceId, "42", 3L, Instant.parse("2026-12-28T12:00:00Z"),
                5, "IllegalStateException");
        var slice = new QuarantineSlice(List.of(event), 2);
        var json = mapper.writeValueAsString(slice);

        assertEquals(slice, mapper.readValue(json, QuarantineSlice.class));
        var item = mapper.readTree(json).get("content").get(0);
        assertFalse(item.has("originalMessage"));
        assertEquals(new ReplayRequest(stage, sourceId, "42", 3L), mapper.treeToValue(item, ReplayRequest.class));
    }
}
