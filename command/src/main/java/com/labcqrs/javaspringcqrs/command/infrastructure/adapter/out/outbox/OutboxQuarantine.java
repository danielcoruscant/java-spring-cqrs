package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox;

import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox.dto.OutboxQuarantineRow;
import com.labcqrs.javaspringcqrs.common.delivery.QuarantineSlice;

import jakarta.persistence.EntityManager;
import lombok.RequiredArgsConstructor;

/** Controla as pendências de envio à DLT e consulta os eventos retidos na outbox. */
@Repository
@RequiredArgsConstructor
public class OutboxQuarantine {
    private final EntityManager entities;

    /** Suspende o agendamento e registra a pendência na transação do publicador. */
    @Transactional(propagation = Propagation.MANDATORY)
    public void markPending(OutboxEntry entry, String dltError) {
        entry.nextAttemptAt = null;
        entities.persist(new PendingDltEvent(entry, dltError));
    }

    /** Verifica a retenção manual sem liberar a publicação durante a correção. */
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean hasPending(long eventId) {
        return entities.find(PendingDltEvent.class, eventId) != null;
    }

    /** Remove a pendência durante o reprocessamento e informa se ela existia. */
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean releasePending(long eventId) {
        return entities.createQuery("delete from PendingDltEvent p where p.eventId = :id")
                .setParameter("id", eventId).executeUpdate() == 1;
    }

    /** Lista eventos retidos por data decrescente, com filtro opcional por produto e total antes da paginação. */
    @Transactional(readOnly = true)
    public QuarantineSlice fetch(Integer productId, int offset, int limit) {
        String from = " from OutboxEntry e left join PendingDltEvent p on p.eventId = e.id"
                + " where (e.deadLetteredAt is not null or p.eventId is not null)"
                + (productId == null ? "" : " and e.productId = :productId");
        var count = entities.createQuery("select count(e)" + from, Long.class);
        var rows = entities.createQuery("""
                select e.id, e.productId, e.replayVersion, e.deadLetteredAt, e.attempts, e.lastError,
                       p.pendingSince, e.dltFailures, p.dltError
                """ + from + " order by coalesce(p.pendingSince, e.deadLetteredAt) desc, e.id desc", OutboxQuarantineRow.class);
        if (productId != null) {
            count.setParameter("productId", productId);
            rows.setParameter("productId", productId);
        }
        long total = count.getSingleResult();
        var content = rows.setFirstResult(offset).setMaxResults(limit).getResultList();
        return new QuarantineSlice(content.stream().map(row -> java.util.Objects.requireNonNull(row).summary()).toList(), total);
    }
}
