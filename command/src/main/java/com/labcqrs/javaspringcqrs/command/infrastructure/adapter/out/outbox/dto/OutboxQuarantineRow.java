package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox.dto;

import java.time.Instant;

import com.labcqrs.javaspringcqrs.common.delivery.QuarantinedEvent;

/** Reúne os metadados do evento sem carregar o conteúdo original. */
public record OutboxQuarantineRow(long id, int productId, long replayVersion, Instant deadLetteredAt,
                                  int attempts, String lastError) {
    public QuarantinedEvent summary() {
        return new QuarantinedEvent("outbox", Long.toString(id), Integer.toString(productId),
                replayVersion, deadLetteredAt, attempts, lastError);
    }
}
