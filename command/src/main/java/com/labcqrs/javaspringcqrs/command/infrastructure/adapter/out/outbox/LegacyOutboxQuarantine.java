package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox;

import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import lombok.RequiredArgsConstructor;

/** Incorpora as pendências de instalações anteriores antes do início dos publicadores. */
@Component
@RequiredArgsConstructor
public class LegacyOutboxQuarantine implements SmartInitializingSingleton {
    private final JdbcTemplate db;
    private final TransactionTemplate transactions;

    @Override
    public void afterSingletonsInstantiated() {
        transactions.executeWithoutResult(tx -> {
            if (db.queryForObject("""
                    SELECT COUNT(*) FROM information_schema.tables
                    WHERE table_schema = DATABASE() AND table_name = 'pending_dlt_events'
                    """, Integer.class) > 0) {
                db.update("""
                        UPDATE outbox_events e JOIN pending_dlt_events p ON p.event_id = e.id
                        SET e.dead_lettered_at = COALESCE(e.dead_lettered_at, p.pending_since),
                            e.next_attempt_at = NULL
                        """);
                // Remove apenas referências já incorporadas. A FK antiga impediria concluir o evento.
                db.update("""
                        DELETE p FROM pending_dlt_events p JOIN outbox_events e ON e.id = p.event_id
                        WHERE e.dead_lettered_at IS NOT NULL
                        """);
            }
            if (db.queryForObject("""
                    SELECT COUNT(*) FROM information_schema.columns
                    WHERE table_schema = DATABASE() AND table_name = 'outbox_events' AND column_name = 'dlt_failures'
                    """, Integer.class) > 0) {
                db.update("""
                        UPDATE outbox_events SET dead_lettered_at = COALESCE(dead_lettered_at, CURRENT_TIMESTAMP(6)),
                            next_attempt_at = NULL, dlt_failures = 0 WHERE dlt_failures > 0
                        """);
            }
        });
    }
}
