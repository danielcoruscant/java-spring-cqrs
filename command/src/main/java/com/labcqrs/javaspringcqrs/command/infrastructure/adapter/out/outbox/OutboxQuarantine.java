package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox;

import java.time.Instant;

import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import com.labcqrs.javaspringcqrs.common.delivery.QuarantineSlice;
import com.labcqrs.javaspringcqrs.common.delivery.QuarantinedEvent;
import com.labcqrs.javaspringcqrs.common.delivery.QuarantinedEvent.PendingDlt;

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

    /** Remove a pendência durante o reprocessamento e informa se ela existia. */
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean releasePending(long eventId) {
        return entities.createQuery("delete from PendingDltEvent p where p.eventId = :id")
                .setParameter("id", eventId).executeUpdate() == 1;
    }

    /** Reúne os metadados do evento e da pendência sem carregar o conteúdo original. */
    private record Row(long id, int productId, long replayVersion, Instant deadLetteredAt, int attempts,
                       String lastError, Instant pendingSince, int dltFailures, String dltError) {
        /** Inclui os dados de falha da DLT somente se houver uma pendência. */
        QuarantinedEvent summary() {
            return new QuarantinedEvent("outbox", Long.toString(id), Integer.toString(productId),
                    replayVersion, deadLetteredAt, attempts, lastError,
                    pendingSince == null ? null : new PendingDlt(pendingSince, dltFailures, dltError));
        }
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
                """ + from + " order by coalesce(p.pendingSince, e.deadLetteredAt) desc, e.id desc", Row.class);
        if (productId != null) {
            count.setParameter("productId", productId);
            rows.setParameter("productId", productId);
        }
        long total = count.getSingleResult();
        var content = rows.setFirstResult(offset).setMaxResults(limit).getResultList();
        return new QuarantineSlice(content.stream().map(Row::summary).toList(), total);
    }
}
