package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.transaction.annotation.Transactional;

import lombok.RequiredArgsConstructor;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

/** Observa o tópico final em um grupo independente da projeção. O offset só avança após o commit local. */
@RequiredArgsConstructor
class CdcConfirmationListener {
    private final JdbcClient db;
    private final ObjectMapper mapper;

    @KafkaListener(topics = "tp-query", groupId = "cqrs-outbox-cdc-confirmations")
    @Transactional
    public void receive(ConsumerRecord<byte[], byte[]> record) {
        if (record.key() == null || record.value() == null) {
            return;
        }
        long eventId;
        try {
            var id = mapper.readTree(record.value()).path("eventId");
            if (!id.isIntegralNumber() || !id.canConvertToLong() || id.asLong() <= 0) {
                return;
            }
            eventId = id.asLong();
        } catch (JacksonException malformed) {
            // Legados e mensagens inválidas não autorizam a limpeza.
            return;
        }

        // A comparação binária inclui o envelope inteiro e evita a collation insensível a maiúsculas.
        // Uma reentrega, mesmo em outro offset, não reinicia o prazo de retenção.
        db.sql("""
                INSERT INTO outbox_cdc_confirmations
                    (event_id, product_id, payload_sha256, topic, kafka_partition, kafka_offset, confirmed_at)
                SELECT e.id, e.product_id, SHA2(e.payload, 256), :topic, :partition, :offset, CURRENT_TIMESTAMP(6)
                FROM outbox_cdc e
                WHERE e.id = :id
                  AND CAST(CAST(e.product_id AS CHAR) AS BINARY) = :productKey
                  AND CAST(e.payload AS BINARY) = :message
                ON DUPLICATE KEY UPDATE event_id = outbox_cdc_confirmations.event_id
                """)
                .param("topic", record.topic()).param("partition", record.partition()).param("offset", record.offset())
                .param("id", eventId).param("productKey", record.key()).param("message", record.value()).update();
    }
}
