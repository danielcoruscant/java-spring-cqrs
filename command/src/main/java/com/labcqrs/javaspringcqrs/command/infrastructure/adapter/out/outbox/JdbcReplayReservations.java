package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;

import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionTemplate;

import com.labcqrs.javaspringcqrs.command.application.exception.ReplayUnavailableException;
import com.labcqrs.javaspringcqrs.command.application.port.out.ReplayLease;
import com.labcqrs.javaspringcqrs.command.application.port.out.ReplayReservations;
import com.labcqrs.javaspringcqrs.common.delivery.ReplayRequest;

import lombok.RequiredArgsConstructor;

/** Transações curtas para coordenar réplicas do command sem manter locks durante chamadas HTTP. */
@Repository
@RequiredArgsConstructor
class JdbcReplayReservations implements ReplayReservations {
    private final JdbcTemplate db;
    private final TransactionTemplate transactions;
    private final ReplayLeaseProperties policy;

    @Override
    public ReplayLease open() {
        return new JdbcReplayLease(this, policy.heartbeatInterval());
    }

    List<ReplayRequest> reserve(String execution, List<ReplayRequest> candidates) {
        var keys = candidates.stream().map(this::key).sorted().toList();
        try {
            return transactions.execute(tx -> {
                // Proteção adicional se o processo morrer antes de fechar a execução.
                db.update("""
                        DELETE FROM quarantine_replay_reservations
                        WHERE expires_at <= CURRENT_TIMESTAMP(6)
                        """);
                var values = String.join(",", Collections.nCopies(keys.size(),
                        "(?,?,CURRENT_TIMESTAMP(6),TIMESTAMPADD(MICROSECOND,?,CURRENT_TIMESTAMP(6)))"));
                var params = new ArrayList<Object>();
                for (var key : keys) {
                    params.add(key);
                    params.add(execution);
                    params.add(policy.leaseMicros());
                }
                db.update("""
                        INSERT INTO quarantine_replay_reservations(event_key, execution_id, reserved_at, expires_at)
                        VALUES %s ON DUPLICATE KEY UPDATE event_key = event_key
                        """.formatted(values), params.toArray());

                var markers = String.join(",", Collections.nCopies(keys.size(), "?"));
                var lookup = new ArrayList<>(keys);
                lookup.add(execution);
                var owned = new HashSet<>(db.queryForList("""
                        SELECT event_key FROM quarantine_replay_reservations
                        WHERE event_key IN (%s) AND execution_id = ?
                        """.formatted(markers), String.class, lookup.toArray()));
                return candidates.stream().filter(item -> owned.contains(key(item))).toList();
            });
        } catch (DataAccessException | TransactionException ex) {
            throw new ReplayUnavailableException(ex);
        }
    }

    boolean owns(String execution, int expected) {
        try {
            return db.queryForObject("""
                    SELECT COUNT(*) FROM quarantine_replay_reservations
                    WHERE execution_id = ? AND expires_at > CURRENT_TIMESTAMP(6)
                    """, Integer.class, execution) == expected;
        } catch (DataAccessException ex) {
            throw new ReplayUnavailableException(ex);
        }
    }

    /** Uma reserva vencida nunca é reativada, mesmo que ainda não tenha sido removida. */
    boolean renew(String execution, int expected) {
        return db.update("""
                UPDATE quarantine_replay_reservations
                SET expires_at = TIMESTAMPADD(MICROSECOND, ?, CURRENT_TIMESTAMP(6))
                WHERE execution_id = ? AND expires_at > CURRENT_TIMESTAMP(6)
                """, policy.leaseMicros(), execution) == expected;
    }

    void release(String execution) {
        try {
            db.update("DELETE FROM quarantine_replay_reservations WHERE execution_id = ?", execution);
        } catch (DataAccessException ex) {
            throw new ReplayUnavailableException(ex);
        }
    }

    private String key(ReplayRequest item) {
        return item.stage() + "/" + item.sourceId() + "/" + item.replayVersion();
    }
}
