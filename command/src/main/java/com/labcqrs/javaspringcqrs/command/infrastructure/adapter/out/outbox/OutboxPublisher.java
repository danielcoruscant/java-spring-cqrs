package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox;

import java.time.Instant;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import com.labcqrs.javaspringcqrs.common.delivery.DeadLetter;
import com.labcqrs.javaspringcqrs.common.delivery.RetryPolicy;
import com.labcqrs.javaspringcqrs.common.domain.event.CommandEvent;

import lombok.extern.slf4j.Slf4j;
import tools.jackson.databind.ObjectMapper;

/**
 * Publica eventos da outbox no Kafka com o ID do produto como chave. Mantém o bloqueio do registro até o fim
 * da transação de cada tentativa.
 */
@Component
@Slf4j
public class OutboxPublisher {
    private final OutboxRepository entries;
    private final TransactionTemplate transactions;
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper mapper;
    private final RetryPolicy retry;
    private final OutboxQuarantine quarantine;
    private final int batchSize;

    /** Exige um lote de pelo menos um evento por ciclo de publicação. */
    OutboxPublisher(OutboxRepository entries, TransactionTemplate transactions,
            KafkaTemplate<String, String> kafka, ObjectMapper mapper, RetryPolicy retry,
            OutboxQuarantine quarantine, @Value("${outbox.batch-size}") int batchSize) {
        if (batchSize < 1) {
            throw new IllegalArgumentException("outbox.batch-size must be positive");
        }
        this.entries = entries;
        this.transactions = transactions;
        this.kafka = kafka;
        this.mapper = mapper;
        this.retry = retry;
        this.quarantine = quarantine;
        this.batchSize = batchSize;
    }

    /**
     * Processa até o limite do lote, um evento por transação. Encerra o ciclo quando não há registros
     * disponíveis.
     */
    @Scheduled(fixedDelayString = "${outbox.poll-delay-ms:1000}")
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

    /**
     * Aguarda a confirmação do Kafka e registra falhas com esperas independentes para o tópico normal e o
     * tópico de erros (DLT).
     */
    private void publish(OutboxEntry entry) {
        String key = Integer.toString(entry.productId);
        // O limite pode ter sido reduzido desde a última tentativa.
        if (entry.dltFailures >= retry.maxDltAttempts()) {
            markPending(entry, null);
            return;
        }
        // Depois da primeira falha na DLT, as novas tentativas continuam nesse tópico.
        boolean toDlt = entry.dltFailures > 0 || entry.attempts >= retry.maxAttempts();
        try {
            var topic = toDlt ? DeadLetter.TOPIC : "tp-query";
            kafka.send(topic, key, message(entry, key, toDlt)).get(15, TimeUnit.SECONDS);
        } catch (InterruptedException ex) {
            // Preserva a interrupção e propaga a falha para desfazer a transação.
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted publishing event " + entry.id, ex);
        } catch (ExecutionException | TimeoutException | RuntimeException ex) {
            Throwable cause = ex instanceof ExecutionException ? ex.getCause() : ex;
            if (toDlt) {
                entry.dltFailures++;
                if (entry.dltFailures >= retry.maxDltAttempts()) {
                    markPending(entry, cause.getClass().getName());
                    return;
                }
                entry.nextAttemptAt = Instant.now().plusMillis(retry.delayMs(entry.dltFailures));
            } else {
                entry.lastError = cause.getClass().getName();
                // Ao esgotar as tentativas normais, a DLT fica elegível sem espera adicional.
                entry.nextAttemptAt = ++entry.attempts >= retry.maxAttempts() ? null
                        : Instant.now().plusMillis(retry.delayMs(entry.attempts));
            }
            log.warn("Outbox event {} product {} failed (attempt {}, DLT failures {}): {}",
                    entry.id, key, entry.attempts, entry.dltFailures, cause.getClass().getName());
            return;
        }
        if (toDlt) {
            // Manter o evento na outbox impede que o próximo do produto passe à frente da quarentena.
            entry.deadLetteredAt = Instant.now();
            log.error("Quarantined outbox event {} for product {}", entry.id, key);
        } else {
            // Se o processo cair entre a confirmação e o commit, o reenvio terá o mesmo eventId.
            entries.delete(entry);
        }
    }

    /** Suspende a publicação automática e registra a necessidade de reprocessamento manual. */
    private void markPending(OutboxEntry entry, String error) {
        quarantine.markPending(entry, error);
        log.error("Outbox event {} product {} needs manual replay after {} DLT failures",
                entry.id, entry.productId, entry.dltFailures);
    }

    /** Monta o evento com o ID da outbox. Para a DLT, inclui o erro e a versão do ciclo de quarentena. */
    private String message(OutboxEntry entry, String key, boolean toDlt) {
        String original;
        try {
            var event = new CommandEvent<>(entry.id, entry.eventType, mapper.readTree(entry.payload));
            original = mapper.writeValueAsString(event);
        } catch (RuntimeException ex) {
            if (!toDlt) {
                throw ex;
            }
            // Mesmo um conteúdo inválido precisa ser preservado para diagnóstico na DLT.
            original = entry.payload;
        }
        return toDlt ? mapper.writeValueAsString(new DeadLetter("outbox", entry.id.toString(), key,
                entry.attempts, entry.lastError, original, entry.replayVersion)) : original;
    }
}
