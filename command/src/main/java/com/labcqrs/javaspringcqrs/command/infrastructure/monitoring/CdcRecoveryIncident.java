package com.labcqrs.javaspringcqrs.command.infrastructure.monitoring;

import java.time.Instant;

import com.labcqrs.javaspringcqrs.common.delivery.RetryPolicy;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.Getter;

/** Um orçamento compartilhado por conector, inclusive após reinício do command. */
@Entity
@Table(name = "cdc_task_recovery")
@Getter
class CdcRecoveryIncident {
    @Id
    private String connector;
    private int attempts;
    private Instant nextAttemptAt;
    private Instant runningSince;
    private boolean exhausted;

    protected CdcRecoveryIncident() {}

    CdcRecoveryIncident(String connector, Instant now, RetryPolicy policy) {
        this.connector = connector;
        this.nextAttemptAt = now.plusMillis(policy.delayMs(1));
    }

    CdcRecoveryEvent observe(CdcTaskState state, Instant now, RetryPolicy policy, long stableMs) {
        if (state == CdcTaskState.RUNNING) {
            if (runningSince == null) {
                runningSince = now;
            }
            return now.isBefore(runningSince.plusMillis(stableMs)) ? null : CdcRecoveryEvent.RECOVERED;
        }
        runningSince = null;
        if (state != CdcTaskState.FAILED || exhausted || now.isBefore(nextAttemptAt)) {
            return null;
        }
        // Aguarda uma nova leitura após a última tentativa, inclusive se o Connect respondeu 202.
        if (attempts >= policy.maxAttempts()) {
            exhausted = true;
            nextAttemptAt = null;
            return CdcRecoveryEvent.EXHAUSTED;
        }
        attempts++;
        nextAttemptAt = now.plusMillis(policy.delayMs(attempts + 1));
        return CdcRecoveryEvent.RESTART;
    }
}
