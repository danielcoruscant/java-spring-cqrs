package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.labcqrs.javaspringcqrs.common.delivery.InvalidPayloadCorrectionException;
import com.labcqrs.javaspringcqrs.common.delivery.PayloadCorrection;
import com.labcqrs.javaspringcqrs.common.delivery.QuarantineSlice;
import com.labcqrs.javaspringcqrs.common.delivery.ReplayRequest;
import com.labcqrs.javaspringcqrs.common.domain.event.EventType;

import lombok.RequiredArgsConstructor;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/** Corrige ou libera um evento retido preservando sua posição e seu ID. */
@Service
@RequiredArgsConstructor
public class OutboxReplay {
    private final OutboxRepository entries;
    private final JdbcTemplate db;
    private final ObjectMapper mapper;

    /** Mantém o bloqueio até o commit para serializar edição, liberação e publicação. */
    private OutboxEntry lockedHead(long sourceId, int productId, long version) {
        return entries.findFirstByProductIdOrderByIdAsc(productId)
                .filter(entry -> entry.id == sourceId && entry.replayVersion == version)
                .orElse(null);
    }

    @Transactional
    public boolean correctPayload(PayloadCorrection request) {
        var head = lockedHead(Long.parseLong(request.sourceId()), Integer.parseInt(request.productKey()),
                request.replayVersion());
        if (head == null || head.deadLetteredAt == null) {
            return false;
        }
        request.validateFor(head.eventType, previousReview(head));
        var json = mapper.writeValueAsString(request.payload());
        if (json.getBytes(StandardCharsets.UTF_8).length > 65_535) {
            throw new InvalidPayloadCorrectionException("Payload exceeds outbox TEXT capacity");
        }
        head.payload = json;
        head.replayVersion++;
        return true;
    }

    private JsonNode previousReview(OutboxEntry entry) {
        if (entry.eventType != EventType.REVIEW_CREATED) {
            return null;
        }
        try {
            return mapper.readTree(entry.payload);
        } catch (JacksonException malformed) {
            // O tipo e o produto da outbox continuam disponíveis mesmo quando o JSON está corrompido.
            return null;
        }
    }

    /**
     * Reagenda apenas o primeiro evento do produto se a identidade, a versão e o estado de quarentena ainda
     * coincidirem.
     */
    @Transactional
    public boolean requeue(long sourceId, int productId, long version) {
        var head = lockedHead(sourceId, productId, version);
        if (head == null || head.deadLetteredAt == null) {
            return false;
        }
        head.attempts = 0;
        head.lastError = null;
        head.deadLetteredAt = null;
        head.nextAttemptAt = null;
        // Uma solicitação repetida com a versão anterior deixa de ser válida.
        head.replayVersion++;
        return true;
    }

    public List<ReplayRequest> candidates(Integer productId, String before) {
        String sql = """
                SELECT id, product_id, replay_version FROM outbox_events
                WHERE dead_lettered_at IS NOT NULL
                """;
        var params = new ArrayList<Object>();
        if (productId != null) {
            sql += " AND product_id = ?";
            params.add(productId);
        }
        if (before != null) {
            sql += " AND id < ?";
            params.add(Long.parseLong(before));
        }
        params.add(QuarantineSlice.MAX_SIZE);
        return db.query(sql + " ORDER BY id DESC LIMIT ?", (rs, row) ->
                new ReplayRequest("outbox", rs.getString(1), rs.getString(2), rs.getLong(3)), params.toArray());
    }

    /** Libera no próprio registro. O NOT EXISTS do publicador ainda exige o menor ID do produto. */
    @Transactional
    public int requeueBatch(List<ReplayRequest> selection) {
        var params = new ArrayList<Object>();
        for (var item : selection) {
            params.add(Long.parseLong(item.sourceId()));
            params.add(Integer.parseInt(item.productKey()));
            params.add(item.replayVersion());
        }
        String tuples = String.join(",", Collections.nCopies(selection.size(), "(?,?,?)"));
        return db.update("""
                UPDATE outbox_events SET attempts=0, last_error=NULL, dead_lettered_at=NULL,
                       next_attempt_at=NULL, replay_version=replay_version+1
                WHERE dead_lettered_at IS NOT NULL AND (id, product_id, replay_version) IN (%s)
                """.formatted(tuples), params.toArray());
    }
}
