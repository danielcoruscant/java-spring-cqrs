package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import com.labcqrs.javaspringcqrs.command.application.exception.ReplayUnavailableException;
import com.labcqrs.javaspringcqrs.command.application.port.out.ReplayLease;
import com.labcqrs.javaspringcqrs.common.delivery.ReplayRequest;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

/** Uma execução por requisição. O monitor coordena apenas a reserva, a renovação e a limpeza locais. */
@Slf4j
@RequiredArgsConstructor
final class JdbcReplayLease implements ReplayLease {
    private final JdbcReplayReservations store;
    private final Duration interval;
    private final String execution = UUID.randomUUID().toString();
    private int expected;
    private Thread heartbeat;
    private ReplayUnavailableException failure;
    private boolean closed;

    @Override
    public synchronized List<ReplayRequest> reserve(List<ReplayRequest> candidates) {
        ensureActive();
        var owned = store.reserve(execution, candidates);
        expected += owned.size();
        checkOwnership();
        if (expected > 0 && heartbeat == null) {
            heartbeat = Thread.ofVirtual().name("quarantine-heartbeat-" + execution).start(this::runHeartbeat);
        }
        return owned;
    }

    @Override
    public synchronized void checkOwnership() {
        ensureActive();
        if (expected > 0 && !store.owns(execution, expected)) {
            throw lost(new IllegalStateException("Replay reservation expired or reassigned"));
        }
    }

    private void ensureActive() {
        if (closed) {
            throw new IllegalStateException("Replay lease closed");
        }
        if (failure != null) {
            throw failure;
        }
    }

    private void runHeartbeat() {
        try {
            do {
                Thread.sleep(interval);
            } while (renew());
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }

    private synchronized boolean renew() {
        if (closed || failure != null) {
            return false;
        }
        try {
            if (store.renew(execution, expected)) {
                return true;
            }
            lost(new IllegalStateException("Incomplete replay lease renewal"));
        } catch (RuntimeException ex) {
            lost(ex);
        }
        return false;
    }

    private ReplayUnavailableException lost(RuntimeException cause) {
        log.warn("Replay lease {} lost with {} reservations ({})", execution, expected, cause.getClass().getSimpleName());
        failure = new ReplayUnavailableException(cause);
        return failure;
    }

    @Override
    public synchronized void close() {
        closed = true;
        if (heartbeat != null) {
            heartbeat.interrupt();
        }
        store.release(execution);
    }
}
