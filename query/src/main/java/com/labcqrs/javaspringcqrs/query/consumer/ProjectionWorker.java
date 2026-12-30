package com.labcqrs.javaspringcqrs.query.consumer;

import java.time.Instant;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.labcqrs.javaspringcqrs.common.delivery.DeadLetter;
import com.labcqrs.javaspringcqrs.common.delivery.QuarantinedEvent.PendingDlt;
import com.labcqrs.javaspringcqrs.common.delivery.RetryPolicy;

import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import tools.jackson.databind.ObjectMapper;

/** Processa a inbox por produto e encaminha falhas persistentes ao tópico de erros (DLT). */
@Component
@EnableScheduling
@ConditionalOnProperty(name = "projection.scheduling.enabled", matchIfMissing = true)
@RequiredArgsConstructor
@Slf4j
class ProjectionWorker {
    private final ProjectionInbox inbox;
    private final ProductConsumer consumer;
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper mapper;
    private final RetryPolicy retry;

    /** Prepara os índices da inbox quando o processamento agendado está habilitado. */
    @PostConstruct
    void initialize() {
        inbox.ensureIndex();
    }

    /**
     * Tenta reservar a primeira mensagem disponível de cada produto e decide entre projeção, envio à DLT e
     * intervenção manual.
     */
    @Scheduled(fixedDelayString = "${projection.poll-delay-ms:250}")
    void drain() {
        for (var id : inbox.readyHeads(Instant.now())) {
            var entry = inbox.claim(id, Instant.now());
            // Outra instância pode ter reservado ou concluído a mensagem após a seleção.
            if (entry == null) {
                continue;
            }
            // Uma redução do limite também vale para falhas já registradas.
            if (entry.dltFailures >= retry.maxDltAttempts()) {
                markPending(entry, null);
                inbox.release(entry);
            } else if (entry.dltFailures > 0 || entry.attempts >= retry.maxAttempts()) {
                // Uma falha no envio à DLT mantém as próximas tentativas nessa etapa.
                sendToDlt(entry);
            } else {
                project(entry);
            }
        }
    }

    /**
     * Conclui mensagens aplicadas ou ignoradas pela projeção. Em caso de falha, registra o erro e libera a
     * reserva.
     */
    private void project(PendingProjection entry) {
        try {
            consumer.processProductMessage(entry.productKey, entry.message);
        } catch (RuntimeException ex) {
            entry.lastError = ex.getClass().getName();
            // Ao esgotar as tentativas, libera o envio à DLT já no próximo ciclo.
            entry.nextAttemptAt = ++entry.attempts >= retry.maxAttempts() ? Instant.now()
                    : Instant.now().plusMillis(retry.delayMs(entry.attempts));
            inbox.release(entry);
            log.warn("Projection {} product {} failed on attempt {}: {}",
                    entry.id, entry.productKey, entry.attempts, entry.lastError);
            return;
        }
        inbox.complete(entry);
    }

    /**
     * Envia uma cópia do evento com o erro original. Após a confirmação, mantém a mensagem na inbox até o
     * reprocessamento manual.
     */
    private void sendToDlt(PendingProjection entry) {
        var letter = new DeadLetter("projection", entry.id, entry.productKey,
                entry.attempts, entry.lastError, entry.message, entry.replayVersion);
        try {
            kafka.send(DeadLetter.TOPIC, entry.productKey, mapper.writeValueAsString(letter))
                    .get(15, TimeUnit.SECONDS);
            entry.deadLetteredAt = Instant.now();
            entry.nextAttemptAt = null;
            log.error("Quarantined projection {} for product {}", entry.id, entry.productKey);
        } catch (InterruptedException ex) {
            // Preserva a interrupção e deixa a reserva expirar para permitir a retomada.
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted sending to DLT", ex);
        } catch (ExecutionException | TimeoutException | RuntimeException ex) {
            entry.dltFailures++;
            if (entry.dltFailures >= retry.maxDltAttempts()) {
                Throwable cause = ex instanceof ExecutionException ? ex.getCause() : ex;
                markPending(entry, cause.getClass().getName());
            } else {
                entry.nextAttemptAt = Instant.now().plusMillis(retry.delayMs(entry.dltFailures));
                log.warn("DLT send failed for {} on attempt {}", entry.id, entry.dltFailures);
            }
        }
        inbox.release(entry);
    }

    /** Suspende as tentativas automáticas quando também se esgota o limite de envios à DLT. */
    private void markPending(PendingProjection entry, String error) {
        entry.nextAttemptAt = null;
        entry.pendingDlt = new PendingDlt(Instant.now(), entry.dltFailures, error);
        log.error("Projection {} product {} needs manual replay after {} DLT failures",
                entry.id, entry.productKey, entry.dltFailures);
    }
}
