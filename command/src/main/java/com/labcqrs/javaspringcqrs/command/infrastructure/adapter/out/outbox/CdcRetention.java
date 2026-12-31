package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.annotation.Transactional;

import lombok.extern.slf4j.Slf4j;

/** A retenção conta a partir da confirmação no MySQL, independentemente da idade do evento. */
@Slf4j
class CdcRetention {
    private final JdbcClient db;
    private final long retentionSeconds;
    private final int batchSize;

    CdcRetention(JdbcClient db, long retentionSeconds, int batchSize) {
        if (retentionSeconds < 0 || batchSize < 1) {
            throw new IllegalArgumentException("Invalid outbox.cdc retention-seconds or batch-size");
        }
        this.db = db;
        this.retentionSeconds = retentionSeconds;
        this.batchSize = batchSize;
    }

    /** Bloqueia as duas linhas até o DELETE. A FK remove o comprovante na mesma transação. */
    @Scheduled(fixedDelayString = "${outbox.cdc.cleanup-interval-ms}")
    @Transactional
    public void clean() {
        var ids = db.sql("""
                SELECT e.id
                FROM outbox_cdc_confirmations c JOIN outbox_cdc e ON e.id = c.event_id
                WHERE c.confirmed_at <= TIMESTAMPADD(SECOND, :age, CURRENT_TIMESTAMP(6))
                  AND c.topic = 'tp-query' AND c.product_id = e.product_id
                  AND c.payload_sha256 = SHA2(e.payload, 256)
                ORDER BY c.confirmed_at, c.event_id
                LIMIT :batchSize FOR UPDATE SKIP LOCKED
                """).param("age", -retentionSeconds).param("batchSize", batchSize).query(Long.class).list();
        if (!ids.isEmpty()) {
            int removed = db.sql("DELETE FROM outbox_cdc WHERE id IN (:ids)").param("ids", ids).update();
            log.debug("Removed {} confirmed CDC events", removed);
        }
    }
}
