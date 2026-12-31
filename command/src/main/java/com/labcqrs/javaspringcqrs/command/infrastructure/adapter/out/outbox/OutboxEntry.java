package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox;

import java.time.Instant;

import com.labcqrs.javaspringcqrs.common.domain.event.CommandEvent;
import com.labcqrs.javaspringcqrs.common.domain.event.EventType;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;
import lombok.NoArgsConstructor;
import tools.jackson.databind.ObjectMapper;

/**
 * Evento persistido até a confirmação da publicação normal. O ID gerado define a sequência usada pela
 * projeção, inclusive nas reentregas.
 */
@Entity
@Table(name = "outbox_events", indexes = {
        @Index(name = "outbox_product_order", columnList = "product_id, id"),
        @Index(name = "outbox_quarantine", columnList = "dead_lettered_at, id")
})
@NoArgsConstructor
class OutboxEntry {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    Long id;
    @Column(name = "product_id", nullable = false)
    int productId;
    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    EventType eventType;
    @Column(nullable = false, columnDefinition = "TEXT")
    String payload;

    @Column(nullable = false, columnDefinition = "integer default 0")
    int attempts;
    @Column(nullable = false, columnDefinition = "bigint default 0")
    // Distingue ciclos de quarentena sem alterar a sequência do evento.
    long replayVersion;
    Instant nextAttemptAt;
    @Column(name = "dead_lettered_at")
    Instant deadLetteredAt;
    String lastError;

    /** Contrato de transporte único, inclusive para o payload numérico de exclusão. */
    String message(ObjectMapper mapper) {
        return mapper.writeValueAsString(new CommandEvent<>(id, eventType, mapper.readTree(payload)));
    }

    /** Registra o produto, o tipo e o conteúdo serializado para a primeira publicação. */
    OutboxEntry(int productId, EventType eventType, String payload) {
        this.productId = productId;
        this.eventType = eventType;
        this.payload = payload;
    }
}
