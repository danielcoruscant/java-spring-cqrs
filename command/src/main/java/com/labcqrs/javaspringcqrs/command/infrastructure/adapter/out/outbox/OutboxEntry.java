package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox;

import java.time.Instant;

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
    // Contabiliza separadamente as falhas de publicação normal e as de envio à DLT.
    int attempts;
    @Column(nullable = false, columnDefinition = "integer default 0")
    int dltFailures;
    @Column(nullable = false, columnDefinition = "bigint default 0")
    // Distingue ciclos de quarentena sem alterar a sequência do evento.
    long replayVersion;
    Instant nextAttemptAt;
    @Column(name = "dead_lettered_at")
    Instant deadLetteredAt;
    String lastError;

    /** Registra o produto, o tipo e o conteúdo serializado para a primeira publicação. */
    OutboxEntry(int productId, EventType eventType, String payload) {
        this.productId = productId;
        this.eventType = eventType;
        this.payload = payload;
    }
}
