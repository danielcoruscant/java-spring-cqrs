package com.labcqrs.javaspringcqrs.query.consumer.retry;

import org.springframework.util.backoff.BackOffExecution;

import com.labcqrs.javaspringcqrs.common.delivery.RetryPolicy;

import lombok.RequiredArgsConstructor;

/** Mantém a contagem por entrega do Kafka até a mensagem ser gravada na inbox. */
@RequiredArgsConstructor
public final class InboxBackOffExecution implements BackOffExecution {
    private final RetryPolicy retry;
    private int failures;

    /** A entrega deve continuar mesmo depois do limite de tentativas configurado para a projeção. */
    @Override
    public long nextBackOff() {
        return retry.delayMs(++failures);
    }
}
