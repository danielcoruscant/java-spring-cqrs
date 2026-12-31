package com.labcqrs.javaspringcqrs.command.application;

import com.labcqrs.javaspringcqrs.command.application.dto.BatchReplayResult;
import com.labcqrs.javaspringcqrs.command.application.port.out.BatchReplayTarget;
import com.labcqrs.javaspringcqrs.command.application.port.out.ReplayLease;
import com.labcqrs.javaspringcqrs.command.application.port.out.ReplayOutbox;
import com.labcqrs.javaspringcqrs.command.application.port.out.ReplayProjection;
import com.labcqrs.javaspringcqrs.command.application.port.out.ReplayReservations;
import com.labcqrs.javaspringcqrs.common.delivery.QuarantineSlice;

/** Cada chamada consulta as versões atuais. Nenhuma seleção é reutilizada entre requisições. */
public record BatchReplayHandler(ReplayReservations reservations, ReplayOutbox outbox, ReplayProjection projection) {
    public BatchReplayResult execute(Integer productId, String stage) {
        int selected = 0;
        int released = 0;
        try (var lease = reservations.open()) {
            if (!"projection".equals(stage)) {
                var result = replay(lease, outbox, productId);
                selected += result.selected();
                released += result.requeued();
            }
            if (!"outbox".equals(stage)) {
                var result = replay(lease, projection, productId);
                selected += result.selected();
                released += result.requeued();
            }
            lease.checkOwnership();
            return new BatchReplayResult(selected, released, selected - released);
        }
    }

    private BatchReplayResult replay(ReplayLease lease, BatchReplayTarget target, Integer productId) {
        int selected = 0;
        int released = 0;
        String before = null;
        while (true) {
            lease.checkOwnership();
            var page = target.candidates(productId, before);
            if (page.isEmpty()) {
                break;
            }
            selected += page.size();
            var owned = lease.reserve(page);
            if (!owned.isEmpty()) {
                released += target.requeueBatch(owned);
            }
            if (page.size() < QuarantineSlice.MAX_SIZE) {
                break;
            }
            // Avança mesmo quando outra execução reservou toda a página.
            before = page.getLast().sourceId();
        }
        return new BatchReplayResult(selected, released, selected - released);
    }
}
