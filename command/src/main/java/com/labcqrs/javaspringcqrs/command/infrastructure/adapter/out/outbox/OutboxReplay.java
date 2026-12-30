package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox;

import java.nio.charset.StandardCharsets;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.labcqrs.javaspringcqrs.common.delivery.InvalidPayloadCorrectionException;
import com.labcqrs.javaspringcqrs.common.delivery.PayloadCorrection;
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
    private final OutboxQuarantine quarantine;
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
        if (head == null || (head.deadLetteredAt == null && !quarantine.hasPending(head.id))) {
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
        if (head == null) {
            return false;
        }
        // Sem confirmação da DLT, só há quarentena se existir uma pendência de envio.
        if (head.deadLetteredAt == null && !quarantine.releasePending(sourceId)) {
            return false;
        }
        head.attempts = 0;
        head.dltFailures = 0;
        head.lastError = null;
        head.deadLetteredAt = null;
        head.nextAttemptAt = null;
        // Uma solicitação repetida com a versão anterior deixa de ser válida.
        head.replayVersion++;
        return true;
    }
}
