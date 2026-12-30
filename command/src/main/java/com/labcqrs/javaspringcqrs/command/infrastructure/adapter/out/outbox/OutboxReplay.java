package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.labcqrs.javaspringcqrs.command.application.port.out.ReplayOutbox;

import lombok.RequiredArgsConstructor;

/** Libera um evento da outbox para uma nova tentativa preservando sua posição e seu ID. */
@Service
@RequiredArgsConstructor
public class OutboxReplay implements ReplayOutbox {
    private final OutboxRepository entries;
    private final OutboxQuarantine quarantine;

    /**
     * Reagenda apenas o primeiro evento do produto se a identidade, a versão e o estado de quarentena ainda
     * coincidirem.
     */
    @Override
    @Transactional
    public boolean requeue(long sourceId, int productId, long version) {
        // O bloqueio coordena a liberação com o publicador e com outras solicitações de reprocessamento.
        var head = entries.findFirstByProductIdOrderByIdAsc(productId).orElse(null);
        if (head == null || head.id != sourceId || head.replayVersion != version) {
            return false;
        }
        // Sem confirmação da DLT, só há quarentena se existir uma pendência de envio.
        if (head.deadLetteredAt == null && !quarantine.releasePending(sourceId)) {
            return false;
        }
        head.attempts = 0;
        head.dltFailures = 0;
        head.lastError = null;
        head.deadLetteredAt = null;
        head.nextAttemptAt = null;
        // Uma solicitação repetida com a versão anterior deixa de ser válida.
        head.replayVersion++;
        return true;
    }
}
