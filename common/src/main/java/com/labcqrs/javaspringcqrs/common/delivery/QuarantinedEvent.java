package com.labcqrs.javaspringcqrs.common.delivery;

import java.time.Instant;

import com.fasterxml.jackson.annotation.JsonInclude;

/** Resumo de uma falha na outbox ou na projeção, sem expor a mensagem original. */
public record QuarantinedEvent(String stage, String sourceId, String productKey, long replayVersion,
                               Instant deadLetteredAt, int attempts, String error,
                               @JsonInclude(JsonInclude.Include.NON_NULL) PendingDlt pendingDlt) {
    /** Registra quando o envio à DLT foi suspenso, quantas falhas ocorreram e o erro disponível. */
    public record PendingDlt(Instant since, int failures, String error) {}

    /** Monta o resumo quando não há pendência de envio à DLT. */
    public QuarantinedEvent(String stage, String sourceId, String productKey, long replayVersion,
                            Instant deadLetteredAt, int attempts, String error) {
        this(stage, sourceId, productKey, replayVersion, deadLetteredAt, attempts, error, null);
    }
}
