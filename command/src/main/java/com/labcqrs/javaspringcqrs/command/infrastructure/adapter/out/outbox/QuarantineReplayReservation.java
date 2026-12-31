package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox;

import java.time.Instant;

import org.hibernate.annotations.ColumnDefault;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;

/** A chave única impede sobreposição entre lotes globais, por produto ou por etapa. */
@Entity
@Table(name = "quarantine_replay_reservations", indexes = {
        @Index(name = "replay_execution", columnList = "execution_id"),
        @Index(name = "replay_expires_at", columnList = "expires_at")
})
class QuarantineReplayReservation {
    @Id
    @Column(name = "event_key", length = 96)
    String eventKey;

    @Column(name = "execution_id", nullable = false, length = 36)
    String executionId;

    @Column(name = "reserved_at", nullable = false)
    Instant reservedAt;

    @Column(name = "expires_at", nullable = false)
    @ColumnDefault("CURRENT_TIMESTAMP(6)")
    Instant expiresAt;
}
