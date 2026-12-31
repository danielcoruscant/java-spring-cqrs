package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;

import tools.jackson.databind.ObjectMapper;

class CdcRetentionTest {
    private final JdbcClient db = mock();

    @Test
    void rejectsInvalidRetentionAndEmptyBatch() {
        assertThrows(IllegalArgumentException.class, () -> new CdcRetention(db, -1, 100));
        assertThrows(IllegalArgumentException.class, () -> new CdcRetention(db, 0, 0));
    }

    @Test
    void neverConfirmsTombstonesMissingKeysOrMalformedIds() {
        var listener = new CdcConfirmationListener(db, new ObjectMapper());
        byte[] key = "42".getBytes(UTF_8);
        listener.receive(new ConsumerRecord<>("tp-query", 0, 0, key, null));
        listener.receive(new ConsumerRecord<>("tp-query", 0, 1, null, "{\"eventId\":1}".getBytes(UTF_8)));
        for (var value : new String[] { "", "{", "{}", "{\"eventId\":-1}", "{\"eventId\":\"1\"}",
                "{\"eventId\":1.5}", "{\"eventId\":9223372036854775808}" }) {
            listener.receive(new ConsumerRecord<>("tp-query", 0, 2, key, value.getBytes(UTF_8)));
        }
        verifyNoInteractions(db);
    }
}
