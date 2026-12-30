package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox;

import java.time.Instant;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.FetchType;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.MapsId;
import jakarta.persistence.OneToOne;
import jakarta.persistence.Table;
import lombok.NoArgsConstructor;

/**
 * Registra o esgotamento das tentativas na DLT e mantém o evento original bloqueando os sucessores até a
 * liberação manual.
 */
@Entity
@Table(name = "pending_dlt_events")
@NoArgsConstructor
class PendingDltEvent {
    @Id
    @Column(name = "event_id")
    Long eventId;

    @MapsId
    @OneToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "event_id")
    OutboxEntry event;

    @Column(nullable = false)
    Instant pendingSince;
    String dltError;

    /** Associa a pendência ao evento e registra a data e o erro disponível. */
    PendingDltEvent(OutboxEntry event, String dltError) {
        this.event = event;
        this.pendingSince = Instant.now();
        this.dltError = dltError;
    }
}
