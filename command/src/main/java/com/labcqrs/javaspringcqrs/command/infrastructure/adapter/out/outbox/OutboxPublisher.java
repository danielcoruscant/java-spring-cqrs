package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox;

import java.time.Instant;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import com.labcqrs.javaspringcqrs.common.delivery.RetryPolicy;

import lombok.extern.slf4j.Slf4j;
import tools.jackson.databind.ObjectMapper;

/**
 * Publica eventos da outbox no Kafka com o ID do produto como chave. Mantém o bloqueio do registro até o fim
 * da transação de cada tentativa.
 */
@Component
@ConditionalOnProperty(name = "outbox.publisher.strategy", havingValue = "polling", matchIfMissing = true)
@Slf4j
public class OutboxPublisher {
    private final OutboxRepository entries;
    private final TransactionTemplate transactions;
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper mapper;
    private final RetryPolicy retry;
    private final int batchSize;

    /** Exige um lote de pelo menos um evento por ciclo de publicação. */
    OutboxPublisher(OutboxRepository entries, TransactionTemplate transactions,
            KafkaTemplate<String, String> kafka, ObjectMapper mapper, RetryPolicy retry,
            @Value("${outbox.batch-size}") int batchSize) {
        if (batchSize < 1) {
            throw new IllegalArgumentException("outbox.batch-size must be positive");
        }
        this.entries = entries;
        this.transactions = transactions;
        this.kafka = kafka;
        this.mapper = mapper;
        this.retry = retry;
        this.batchSize = batchSize;
    }

    /**
     * Processa até o limite do lote, um evento por transação. Encerra o ciclo quando não há registros
     * disponíveis.
     */
    @Scheduled(fixedDelayString = "${outbox.poll-delay-ms:250}")
    public void publishPending() {
        for (int i = 0; i < batchSize; i++) {
            var found = transactions.execute(status -> {
                var ready = entries.findReady(Instant.now());
                ready.ifPresent(this::publish);
                return ready.isPresent();
            });
            if (!Boolean.TRUE.equals(found)) {
                return;
            }
        }
    }

    /** A própria linha conserva o conteúdo, a posição e a falha até a intervenção manual. */
    private void publish(OutboxEntry entry) {
        if (entry.attempts >= retry.maxAttempts()) {
            quarantine(entry);
            return;
        }
        try {
            kafka.send("tp-query", Integer.toString(entry.productId), entry.message(mapper))
                    .get(15, TimeUnit.SECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted publishing event " + entry.id, ex);
        } catch (ExecutionException | TimeoutException | RuntimeException ex) {
            Throwable cause = ex instanceof ExecutionException ? ex.getCause() : ex;
            entry.lastError = cause.getClass().getName();
            if (++entry.attempts >= retry.maxAttempts()) {
                quarantine(entry);
            } else {
                entry.nextAttemptAt = Instant.now().plusMillis(retry.delayMs(entry.attempts));
                log.warn("Outbox event {} product {} failed on attempt {}: {}",
                        entry.id, entry.productId, entry.attempts, entry.lastError);
            }
            return;
        }
        // Se o processo cair entre a confirmação e o commit, o reenvio terá o mesmo eventId.
        entries.delete(entry);
    }

    private void quarantine(OutboxEntry entry) {
        entry.deadLetteredAt = Instant.now();
        entry.nextAttemptAt = null;
        log.error("Quarantined outbox event {} product {} attempts={} error={}",
                entry.id, entry.productId, entry.attempts, entry.lastError);
    }
}
