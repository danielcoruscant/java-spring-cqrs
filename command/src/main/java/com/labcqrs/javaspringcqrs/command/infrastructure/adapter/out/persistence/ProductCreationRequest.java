package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.persistence;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

/** A reserva confirmada continua válida após a publicação do evento ou a exclusão do produto. */
@Entity
@Table(name = "product_creation_requests")
class ProductCreationRequest {
    @Id
    @Column(name = "key_hash", length = 64)
    String keyHash;

    @Column(name = "request_hash", length = 64, nullable = false)
    String requestHash;

    @Column(name = "owner_id", length = 36, nullable = false)
    String ownerId;
}
