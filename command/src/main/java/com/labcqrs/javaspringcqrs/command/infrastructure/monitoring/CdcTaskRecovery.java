package com.labcqrs.javaspringcqrs.command.infrastructure.monitoring;

import java.time.Instant;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.dao.DataAccessException;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

import com.labcqrs.javaspringcqrs.common.delivery.RetryPolicy;

import jakarta.persistence.EntityManager;
import jakarta.persistence.LockModeType;
import jakarta.persistence.PersistenceException;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Component
@ConditionalOnProperty(name = "outbox.publisher.strategy", havingValue = "cdc")
@ConditionalOnProperty(name = "outbox.cdc.recovery.enabled", havingValue = "true")
class CdcTaskRecovery {
    private final KafkaConnectClient connect;
    private final TransactionTemplate transactions;
    private final EntityManager entities;
    private final RetryPolicy policy;
    private final long stableMs;
    private final RestClient webhook;

    CdcTaskRecovery(KafkaConnectClient connect, TransactionTemplate transactions, EntityManager entities,
            @Value("${outbox.cdc.recovery.max-attempts}") int attempts,
            @Value("${outbox.cdc.recovery.initial-delay-ms}") long initial,
            @Value("${outbox.cdc.recovery.max-delay-ms}") long max,
            @Value("${outbox.cdc.recovery.stable-ms}") long stableMs,
            @Value("${outbox.cdc.recovery.alert-url}") String alertUrl) {
        if (stableMs < 1) {
            throw new IllegalArgumentException("CDC recovery stability interval must be positive");
        }
        this.connect = connect;
        this.transactions = transactions;
        this.entities = entities;
        this.policy = new RetryPolicy(attempts, initial, max);
        this.stableMs = stableMs;
        this.webhook = alertUrl.isBlank() ? null : KafkaConnectClient.http().baseUrl(alertUrl).build();
    }

    @Scheduled(fixedDelayString = "${outbox.cdc.recovery.interval-ms}")
    void check() {
        check(Instant.now());
    }

    void check(Instant now) {
        var state = status();
        // A transação termina antes de qualquer POST. Uma falha de commit impede a tentativa.
        CdcRecoveryAlert alert;
        try {
            alert = transactions.execute(tx -> reserve(state, now));
        } catch (DataAccessException | TransactionException | PersistenceException ex) {
            log.error("CDC recovery reservation unavailable connector={} error={}",
                    KafkaConnectClient.CONNECTOR, ex.getClass().getSimpleName());
            return;
        }
        if (alert == null) {
            return;
        }
        switch (alert.event()) {
            case RESTART -> restart(alert);
            case DETECTED -> log.warn("CDC recovery {}", alert);
            case EXHAUSTED -> log.error("CDC recovery {} manual intervention required", alert);
            case RECOVERED -> log.info("CDC recovery {}", alert);
        }
        if (webhook != null && alert.event() != CdcRecoveryEvent.RESTART) {
            try {
                webhook.post().body(alert).retrieve().toBodilessEntity();
            } catch (RestClientException ex) {
                log.warn("CDC recovery webhook unavailable event={} error={}",
                        alert.event(), ex.getClass().getSimpleName());
            }
        }
    }

    private CdcTaskState status() {
        try {
            return CdcTaskState.from(connect.status());
        } catch (RestClientException ex) {
            log.warn("CDC recovery status unavailable error={}", ex.getClass().getSimpleName());
            return CdcTaskState.UNKNOWN;
        }
    }

    private CdcRecoveryAlert reserve(CdcTaskState state, Instant now) {
        String name = KafkaConnectClient.CONNECTOR;
        var incident = entities.find(CdcRecoveryIncident.class, name, LockModeType.PESSIMISTIC_WRITE);
        CdcRecoveryEvent event;
        if (incident == null) {
            if (state != CdcTaskState.FAILED) {
                return null;
            }
            incident = new CdcRecoveryIncident(name, now, policy);
            entities.persist(incident);
            event = CdcRecoveryEvent.DETECTED;
        } else {
            event = incident.observe(state, now, policy, stableMs);
            if (event == null) {
                return null;
            }
            if (event == CdcRecoveryEvent.RECOVERED) {
                entities.remove(incident);
            }
        }
        return new CdcRecoveryAlert(name, event, incident.getAttempts(), policy.maxAttempts(),
                event == CdcRecoveryEvent.RECOVERED ? null : incident.getNextAttemptAt());
    }

    private void restart(CdcRecoveryAlert alert) {
        try {
            connect.restartFailed();
            log.warn("CDC recovery {} restart accepted, awaiting status", alert);
        } catch (RestClientException ex) {
            // Mesmo com timeout o worker pode ter recebido o pedido. Nunca repetir fora da reserva.
            log.warn("CDC recovery {} restart unconfirmed error={}", alert, ex.getClass().getSimpleName());
        }
    }
}
