package com.labcqrs.javaspringcqrs.common.delivery;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import tools.jackson.databind.json.JsonMapper;

class ReplayRequestTest {
    @Test
    void acceptsLegacyVersionAndRejectsInvalidIdentities() {
        var legacy = JsonMapper.builder().build().readValue("""
                {"stage":"outbox","sourceId":"5","productKey":"42"}
                """, ReplayRequest.class);
        assertEquals(0L, legacy.replayVersion());
        assertThrows(IllegalArgumentException.class, () -> new ReplayRequest("outbox", "0", "1", 0L));
        assertThrows(IllegalArgumentException.class, () -> new ReplayRequest("outbox", "2", "0", 0L));
        assertThrows(IllegalArgumentException.class, () -> new ReplayRequest("outbox", "01", "1", 0L));
        assertThrows(IllegalArgumentException.class, () -> new ReplayRequest("outbox", "1", "01", 0L));
        assertThrows(IllegalArgumentException.class, () -> new ReplayRequest("outbox", "1", null, 0L));
        assertThrows(IllegalArgumentException.class, () -> new ReplayRequest("outbox", null, "42", 0L));
        assertThrows(IllegalArgumentException.class, () -> new ReplayRequest("outbox", "5", "", 0L));
        assertThrows(IllegalArgumentException.class, () -> new ReplayRequest("other", "5", "42", 0L));
        assertThrows(IllegalArgumentException.class, () -> new ReplayRequest("projection", "5", "42", 0L));
        assertThrows(IllegalArgumentException.class, () -> new ReplayRequest("projection", "tp-query:0:1", "42", -1L));
        assertEquals(3L, new ReplayRequest("projection", "tp-query:0:1", "42", 3L).replayVersion());
    }

    @Test
    void readsLegacyDeadLetters() {
        var legacy = JsonMapper.builder().build().readValue("""
                {"stage":"outbox","sourceId":"5","productKey":"42","attempts":5,
                 "error":"TimeoutException","originalMessage":"{}"}
                """, DeadLetter.class);
        assertEquals(0L, legacy.replayVersion());
    }

    @Test
    void requiresExplicitToken() {
        assertFalse(ReplayAccess.authorized("", "Bearer "));
        assertFalse(ReplayAccess.authorized("configured", null));
        assertFalse(ReplayAccess.authorized("configured", "Bearer wrong"));
        assertTrue(ReplayAccess.authorized("configured", "Bearer configured"));
    }
}
