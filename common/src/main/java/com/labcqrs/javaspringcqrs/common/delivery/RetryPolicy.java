package com.labcqrs.javaspringcqrs.common.delivery;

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

    /**
     * Calcula a espera após falhas consecutivas. A primeira falha usa o intervalo inicial e as seguintes
     * dobram a espera até o teto configurado.
     */
    public long delayMs(int failures) {
        long delay = initialDelayMs;
        for (int i = 1; i < failures && delay < maxDelayMs; i++) {
            // Testar a metade do teto antes de multiplicar evita estouro de long.
            delay = delay > maxDelayMs / 2 ? maxDelayMs : delay * 2;
        }
        return delay;
    }
}
