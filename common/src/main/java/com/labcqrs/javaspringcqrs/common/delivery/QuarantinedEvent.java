package com.labcqrs.javaspringcqrs.common.delivery;

import java.time.Instant;

/** Resumo de uma falha na outbox ou na projeção, sem expor a mensagem original. */
public record QuarantinedEvent(String stage, String sourceId, String productKey, long replayVersion,
                               Instant deadLetteredAt, int attempts, String error) {}
