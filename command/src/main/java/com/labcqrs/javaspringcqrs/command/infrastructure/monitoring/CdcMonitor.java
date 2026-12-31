package com.labcqrs.javaspringcqrs.command.infrastructure.monitoring;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClientException;

import lombok.extern.slf4j.Slf4j;

/** Monitora a posição durável do Connect e, separadamente, a confirmação no tópico final. */
@Slf4j
@Component
@ConditionalOnProperty(name = "outbox.publisher.strategy", havingValue = "cdc")
@ConditionalOnProperty(name = "outbox.cdc.monitor.enabled", matchIfMissing = true)
class CdcMonitor {
    private final JdbcClient db;
    private final KafkaConnectClient connect;
    private final long maxBytes;
    private final long maxPending;
    private final long maxAge;

    CdcMonitor(JdbcClient db, KafkaConnectClient connect,
            @Value("${outbox.cdc.monitor.max-binlog-bytes}") long maxBytes,
            @Value("${outbox.cdc.monitor.max-pending}") long maxPending,
            @Value("${outbox.cdc.monitor.max-age-seconds}") long maxAge) {
        if (maxBytes < 1 || maxPending < 1 || maxAge < 1) {
            throw new IllegalArgumentException("CDC monitoring thresholds must be positive");
        }
        this.connect = connect;
        this.db = db;
        this.maxBytes = maxBytes;
        this.maxPending = maxPending;
        this.maxAge = maxAge;
    }

    @Scheduled(fixedDelayString = "${outbox.cdc.monitor.interval-ms}")
    void check() {
        try {
            var pending = pending();
            var report = pending.count() >= maxPending || pending.oldestSeconds() >= maxAge
                    ? log.atWarn() : log.atInfo();
            report.log("CDC unconfirmed={} oldest_unconfirmed_seconds={}", pending.count(), pending.oldestSeconds());
        } catch (DataAccessException ex) {
            log.warn("CDC confirmation metrics unavailable: {}", ex.getClass().getSimpleName());
        }
        try {
            var status = connect.status();
            String worker = status.path("connector").path("state").asString("UNKNOWN");
            var state = CdcTaskState.from(status);
            String task = state == CdcTaskState.FAILED ? "FAILED"
                    : status.path("tasks").path(0).path("state").asString("UNKNOWN");
            if (state != CdcTaskState.RUNNING) {
                log.warn("CDC connector={} task={}", worker, task);
                return;
            }
            var offset = connect.offset();
            if (!offset.path("file").isString() || !offset.path("pos").isIntegralNumber()) {
                log.warn("CDC connector={} task={} checkpoint unavailable, verify snapshot", worker, task);
                return;
            }
            String file = offset.get("file").asString();
            long position = offset.get("pos").asLong();
            var files = db.sql("SHOW BINARY LOGS")
                    .query((rs, row) -> new BinlogFile(rs.getString(1), rs.getLong(2))).list();
            long bytes = BinlogFile.backlog(files, file, position);
            if (bytes < 0) {
                log.warn("CDC checkpoint outside retained binlogs file={} position={}", file, position);
                return;
            }
            var report = bytes >= maxBytes ? log.atWarn() : log.atInfo();
            report.log("CDC connector={} task={} file={} position={} binlog_lag_bytes={}",
                    worker, task, file, position, bytes);
        } catch (RestClientException | DataAccessException ex) {
            log.warn("CDC capture metrics unavailable: {}", ex.getClass().getSimpleName());
        }
    }

    PendingConfirmations pending() {
        return db.sql("""
                SELECT COUNT(*), COALESCE(TIMESTAMPDIFF(SECOND, MIN(e.created_at), CURRENT_TIMESTAMP(6)), 0)
                FROM outbox_cdc e LEFT JOIN outbox_cdc_confirmations c
                  ON c.event_id = e.id AND c.topic = 'tp-query' AND c.product_id = e.product_id
                 AND c.payload_sha256 = SHA2(e.payload, 256)
                WHERE c.event_id IS NULL
                """).query((rs, row) -> new PendingConfirmations(rs.getLong(1), rs.getLong(2))).single();
    }
}
