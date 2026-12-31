package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox;

import java.time.Instant;

import org.hibernate.annotations.Immutable;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;
import lombok.NoArgsConstructor;

/** Somente inserções nesta tabela são publicadas pelo conector. O ID vem da sequência comum da outbox. */
@Entity
@Immutable
@Table(name = "outbox_cdc", indexes = @Index(name = "cdc_product_order", columnList = "product_id, id"))
@NoArgsConstructor
class CdcOutboxEntry {
    @Id
    Long id;
    @Column(name = "product_id", nullable = false)
    int productId;
    @Column(name = "event_type", nullable = false)
    String eventType;
    @Column(nullable = false, columnDefinition = "MEDIUMTEXT")
    String payload;
    @Column(name = "created_at", insertable = false, updatable = false, nullable = false,
            columnDefinition = "timestamp(6) default current_timestamp(6)")
    Instant createdAt;

    CdcOutboxEntry(OutboxEntry entry, String message) {
        id = entry.id;
        productId = entry.productId;
        eventType = entry.eventType.name();
        payload = message;
    }
}
