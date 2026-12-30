package com.labcqrs.javaspringcqrs.common.delivery;

/**
 * Cópia enviada à DLT com a mensagem original, a etapa que falhou e os dados para identificar o ciclo de
 * reprocessamento.
 */
public record DeadLetter(String stage, String sourceId, String productKey, int attempts,
                         String error, String originalMessage, Long replayVersion) {
    public static final String TOPIC = "tp-query.DLT";

    /** Atribui o ciclo zero a mensagens antigas sem versão. */
    public DeadLetter {
        replayVersion = replayVersion == null ? 0L : replayVersion;
    }
}
