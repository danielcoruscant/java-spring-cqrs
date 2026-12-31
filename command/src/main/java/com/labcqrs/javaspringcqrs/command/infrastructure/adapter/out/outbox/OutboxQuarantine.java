package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox;

import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox.dto.OutboxQuarantineRow;
import com.labcqrs.javaspringcqrs.common.delivery.QuarantineSlice;

import jakarta.persistence.EntityManager;
import lombok.RequiredArgsConstructor;

/** Consulta os eventos retidos na outbox. */
@Repository
@RequiredArgsConstructor
public class OutboxQuarantine {
    private final EntityManager entities;

    /** Lista eventos retidos por data decrescente, com filtro opcional por produto e total antes da paginação. */
    @Transactional(readOnly = true)
    public QuarantineSlice fetch(Integer productId, int offset, int limit) {
        String from = " from OutboxEntry e where e.deadLetteredAt is not null"
                + (productId == null ? "" : " and e.productId = :productId");
        var count = entities.createQuery("select count(e)" + from, Long.class);
        var rows = entities.createQuery("""
                select e.id, e.productId, e.replayVersion, e.deadLetteredAt, e.attempts, e.lastError
                """ + from + " order by e.deadLetteredAt desc, e.id desc", OutboxQuarantineRow.class);
        if (productId != null) {
            count.setParameter("productId", productId);
            rows.setParameter("productId", productId);
        }
        long total = count.getSingleResult();
        var content = rows.setFirstResult(offset).setMaxResults(limit).getResultList();
        return new QuarantineSlice(content.stream()
                .map(row -> java.util.Objects.requireNonNull(row).summary())
                .toList(), total);
    }
}
