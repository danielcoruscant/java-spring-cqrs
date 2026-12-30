package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox;

import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import com.labcqrs.javaspringcqrs.command.application.port.out.EventOutbox;
import com.labcqrs.javaspringcqrs.command.domain.Product;
import com.labcqrs.javaspringcqrs.command.domain.event.ProductCreated;
import com.labcqrs.javaspringcqrs.command.domain.event.ProductDeleted;
import com.labcqrs.javaspringcqrs.command.domain.event.ProductEvent;
import com.labcqrs.javaspringcqrs.command.domain.event.ProductUpdated;
import com.labcqrs.javaspringcqrs.command.domain.event.ReviewCreated;
import com.labcqrs.javaspringcqrs.common.domain.event.EventType;
import com.labcqrs.javaspringcqrs.common.domain.event.ProductEventPayload;
import com.labcqrs.javaspringcqrs.common.domain.event.ReviewEventPayload;

import jakarta.persistence.EntityManager;
import lombok.RequiredArgsConstructor;
import tools.jackson.databind.ObjectMapper;

/**
 * Converte eventos de domínio em registros da outbox usando os contratos compartilhados com o serviço de
 * leitura.
 */
@Repository
@RequiredArgsConstructor
class JpaEventOutbox implements EventOutbox {
    private final EntityManager entities;
    private final ObjectMapper mapper;

    /** Exige uma transação ativa e grava o conteúdo do evento com o ID do produto usado como chave Kafka. */
    @Override
    @Transactional(propagation = Propagation.MANDATORY)
    public void append(ProductEvent event) {
        OutboxEntry entry = switch (event) {
            case ProductCreated e -> productEntry(EventType.PRODUCT_CREATED, e.product());
            case ProductUpdated e -> productEntry(EventType.PRODUCT_UPDATED, e.product());
            // O evento de exclusão transporta apenas o ID do produto removido.
            case ProductDeleted e -> new OutboxEntry(e.productId(), EventType.PRODUCT_DELETED,
                    mapper.writeValueAsString(e.productId()));
            case ReviewCreated e -> {
                var review = e.review();
                var payload = new ReviewEventPayload(review.id(), review.userName(),
                        review.rating().value(), review.productId());
                yield new OutboxEntry(review.productId(), EventType.REVIEW_CREATED, mapper.writeValueAsString(payload));
            }
        };
        entities.persist(entry);
    }

    /** Serializa os campos compartilhados pelos eventos de criação e atualização. */
    private OutboxEntry productEntry(EventType type, Product product) {
        var payload = new ProductEventPayload(product.id(), product.name(), product.description(),
                product.value(), product.imageUrl());
        return new OutboxEntry(product.id(), type, mapper.writeValueAsString(payload));
    }
}
