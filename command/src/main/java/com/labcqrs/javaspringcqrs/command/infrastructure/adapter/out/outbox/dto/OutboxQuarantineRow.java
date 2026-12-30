package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox.dto;

import java.time.Instant;

import com.labcqrs.javaspringcqrs.common.delivery.PendingDlt;
import com.labcqrs.javaspringcqrs.common.delivery.QuarantinedEvent;

/** Reúne os metadados do evento e da pendência sem carregar o conteúdo original. */
public record OutboxQuarantineRow(long id, int productId, long replayVersion, Instant deadLetteredAt,
                                  int attempts, String lastError, Instant pendingSince, int dltFailures,
                                  String dltError) {
    /** Inclui os dados de falha da DLT somente se houver uma pendência. */
    public QuarantinedEvent summary() {
        return new QuarantinedEvent("outbox", Long.toString(id), Integer.toString(productId),
                replayVersion, deadLetteredAt, attempts, lastError,
                pendingSince == null ? null : new PendingDlt(pendingSince, dltFailures, dltError));
    }
}
