package com.labcqrs.javaspringcqrs.common.delivery;

/** Identifica uma mensagem e o ciclo de quarentena que o operador deseja reprocessar. */
public record ReplayRequest(String stage, String sourceId, String productKey, Long replayVersion) {
    /**
     * Valida a etapa, a chave e a origem. Assume a versão zero para registros legados e rejeita versões
     * negativas.
     */
    public ReplayRequest {
        replayVersion = replayVersion == null ? 0L : replayVersion;
        validateIdentity(stage, sourceId, productKey, replayVersion);
    }

    static void validateIdentity(String stage, String sourceId, String productKey, long replayVersion) {
        if (sourceId == null || productKey == null || productKey.isBlank() || replayVersion < 0) {
            throw new IllegalArgumentException("Missing or invalid replay identity");
        }
        // A outbox usa IDs positivos em formato decimal. A projeção usa tópico, partição e offset.
        if ("outbox".equals(stage)) {
            if (Long.parseLong(sourceId) <= 0 || Integer.parseInt(productKey) <= 0
                    || !sourceId.matches("[1-9][0-9]*") || !productKey.matches("[1-9][0-9]*")) {
                throw new IllegalArgumentException("Expected positive outbox and product IDs");
            }
        } else if (!"projection".equals(stage) || !sourceId.matches("tp-query:[0-9]{1,10}:[0-9]{1,19}")) {
            throw new IllegalArgumentException("Invalid stage or projection position");
        }
    }
}
