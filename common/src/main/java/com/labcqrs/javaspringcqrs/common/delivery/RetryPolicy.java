package com.labcqrs.javaspringcqrs.common.delivery;

import java.util.concurrent.ThreadLocalRandom;
import java.util.random.RandomGenerator;

/**
 * Define limites independentes para o processamento normal e o envio ao tópico de erros (DLT). A primeira
 * tentativa conta nos dois limites.
 */
public record RetryPolicy(int maxAttempts, long initialDelayMs, long maxDelayMs, int maxDltAttempts) {
    /** Usa o mesmo limite nas duas etapas quando o limite da DLT é omitido. */
    public RetryPolicy(int maxAttempts, long initialDelayMs, long maxDelayMs) {
        this(maxAttempts, initialDelayMs, maxDelayMs, maxAttempts);
    }

    /** Exige limites e intervalos positivos, com espera máxima igual ou superior à inicial. */
    public RetryPolicy {
        if (maxAttempts < 1 || maxDltAttempts < 1 || initialDelayMs < 1 || maxDelayMs < initialDelayMs) {
            throw new IllegalArgumentException("Invalid delivery retry configuration");
        }
    }

    /** Sorteia uma espera entre metade e o total do intervalo exponencial, inclusive ao atingir o teto. */
    public long delayMs(int failures) {
        return delayMs(failures, ThreadLocalRandom.current());
    }

    long delayMs(int failures, RandomGenerator random) {
        long delay = initialDelayMs;
        for (int i = 1; i < failures && delay < maxDelayMs; i++) {
            // Testar a metade do teto antes de multiplicar evita estouro de long.
            delay = delay > maxDelayMs / 2 ? maxDelayMs : delay * 2;
        }
        return delay - random.nextLong(delay / 2 + 1);
    }
}
