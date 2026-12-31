package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox;

import java.time.Instant;

import org.hibernate.annotations.OnDelete;
import org.hibernate.annotations.OnDeleteAction;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.FetchType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.MapsId;
import jakarta.persistence.OneToOne;
import jakarta.persistence.Table;

/** Comprovante da primeira entrega observada. A tabela fica fora da captura do Debezium. */
@Entity
@Table(name = "outbox_cdc_confirmations",
        indexes = @Index(name = "cdc_confirmation_age", columnList = "confirmed_at, event_id"))
class CdcConfirmation {
    @Id
    @Column(name = "event_id")
    Long eventId;

    @MapsId
    @OneToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "event_id")
    @OnDelete(action = OnDeleteAction.CASCADE)
    CdcOutboxEntry event;

    @Column(nullable = false)
    int productId;
    @Column(nullable = false, length = 64)
    String payloadSha256;
    @Column(nullable = false)
    String topic;
    @Column(nullable = false)
    int kafkaPartition;
    @Column(nullable = false)
    long kafkaOffset;
    @Column(name = "confirmed_at", nullable = false)
    Instant confirmedAt;
}
