package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import com.labcqrs.javaspringcqrs.command.application.exception.PublicationPendingException;

import jakarta.annotation.PostConstruct;
import jakarta.persistence.EntityManager;
import tools.jackson.databind.ObjectMapper;

/** Impede a troca com pendências, incluindo quarentena e registros CDC sem confirmação operacional. */
@Component
class PublicationStrategy {
    private final EntityManager entities;
    private final ObjectMapper mapper;
    private final boolean cdc;
    private final String otherEntity;

    PublicationStrategy(@Value("${outbox.publisher.strategy:polling}") String strategy,
            EntityManager entities, ObjectMapper mapper) {
        this.entities = entities;
        this.mapper = mapper;
        if (!"polling".equalsIgnoreCase(strategy) && !"cdc".equalsIgnoreCase(strategy)) {
            throw new IllegalArgumentException("outbox.publisher.strategy must be polling or cdc");
        }
        cdc = "cdc".equalsIgnoreCase(strategy);
        otherEntity = cdc ? "OutboxEntry" : "CdcOutboxEntry";
    }

    @PostConstruct
    void requireDrainedOutbox() {
        if (!entities.createQuery("select e.id from " + otherEntity + " e", Long.class)
                .setMaxResults(1).getResultList().isEmpty()) {
            throw new IllegalStateException("Drain " + otherEntity + " before switching outbox.publisher.strategy");
        }
    }

    void store(OutboxEntry entry) {
        // Revalida sob o bloqueio do produto, inclusive se duas instâncias iniciaram com a base vazia.
        if (!entities.createQuery("select e.id from " + otherEntity + " e where e.productId = :product", Long.class)
                .setParameter("product", entry.productId).setMaxResults(1).getResultList().isEmpty()) {
            throw new PublicationPendingException(entry.productId);
        }
        entities.persist(entry);
        if (cdc) {
            // IDENTITY atribui o ID agora. A linha temporária nunca fica visível ao polling após o commit.
            entities.persist(new CdcOutboxEntry(entry, entry.message(mapper)));
            entities.remove(entry);
        }
    }
}
