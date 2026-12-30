package com.labcqrs.javaspringcqrs.command.application;

import com.labcqrs.javaspringcqrs.command.application.port.out.ReplayOutbox;
import com.labcqrs.javaspringcqrs.command.application.port.out.ReplayProjection;

/** Encaminha o pedido de reprocessamento ao responsável pela etapa que falhou. */
public record ReplayHandler(ReplayOutbox outbox, ReplayProjection projection) {
    /**
     * Converte os IDs numéricos da outbox, preserva a posição Kafka da projeção e rejeita etapas
     * desconhecidas.
     */
    public boolean execute(String stage, String sourceId, String productKey, long version) {
        return switch (stage) {
            case "outbox" -> outbox.requeue(Long.parseLong(sourceId), Integer.parseInt(productKey), version);
            case "projection" -> projection.requeue(sourceId, productKey, version);
            default -> throw new IllegalArgumentException("Unknown replay stage");
        };
    }
}
