package com.labcqrs.javaspringcqrs.query.consumer;

import java.time.Instant;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.labcqrs.javaspringcqrs.common.delivery.RetryPolicy;

import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

/** Processa a inbox por produto e retém falhas persistentes no MongoDB. */
@Component
@EnableScheduling
@ConditionalOnProperty(name = "projection.scheduling.enabled", matchIfMissing = true)
@RequiredArgsConstructor
@Slf4j
class ProjectionWorker {
    private final ProjectionInbox inbox;
    private final ProductConsumer consumer;
    private final RetryPolicy retry;

    /** Prepara os índices da inbox quando o processamento agendado está habilitado. */
    @PostConstruct
    void initialize() {
        inbox.ensureIndex();
    }

    @Scheduled(fixedDelayString = "${projection.poll-delay-ms:250}")
    void drain() {
        for (var id : inbox.readyHeads(Instant.now())) {
            var entry = inbox.claim(id, Instant.now());
            // Outra instância pode ter reservado ou concluído a mensagem após a seleção.
            if (entry == null) {
                continue;
            }
            if (entry.attempts >= retry.maxAttempts()) {
                quarantine(entry);
                inbox.release(entry);
            } else {
                project(entry);
            }
        }
    }

    private void project(PendingProjection entry) {
        try {
            consumer.processProductMessage(entry.productKey, entry.message);
        } catch (RuntimeException ex) {
            entry.lastError = ex.getClass().getName();
            if (++entry.attempts >= retry.maxAttempts()) {
                quarantine(entry);
            } else {
                entry.nextAttemptAt = Instant.now().plusMillis(retry.delayMs(entry.attempts));
                log.warn("Projection {} product {} failed on attempt {}: {}",
                        entry.id, entry.productKey, entry.attempts, entry.lastError);
            }
            inbox.release(entry);
            return;
        }
        inbox.complete(entry);
    }

    private void quarantine(PendingProjection entry) {
        entry.deadLetteredAt = Instant.now();
        entry.nextAttemptAt = null;
        log.error("Quarantined projection {} product {} attempts={} error={}",
                entry.id, entry.productKey, entry.attempts, entry.lastError);
    }
}
