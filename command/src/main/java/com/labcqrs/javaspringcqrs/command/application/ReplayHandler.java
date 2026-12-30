package com.labcqrs.javaspringcqrs.command.application;

import com.labcqrs.javaspringcqrs.command.application.port.out.ReplayOutbox;
import com.labcqrs.javaspringcqrs.command.application.port.out.ReplayProjection;
import com.labcqrs.javaspringcqrs.common.delivery.InvalidPayloadCorrectionException;
import com.labcqrs.javaspringcqrs.common.delivery.PayloadCorrection;

/** Encaminha o pedido de reprocessamento ao responsável pela etapa que falhou. */
public record ReplayHandler(ReplayOutbox outbox, ReplayProjection projection) {
    /** Encaminha a correção para a base que mantém a mensagem retida. */
    public boolean correctPayload(PayloadCorrection request) {
        return switch (request.stage()) {
            case "outbox" -> outbox.correctPayload(request);
            case "projection" -> projection.correctPayload(request);
            default -> throw new InvalidPayloadCorrectionException("Unknown correction stage");
        };
    }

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
