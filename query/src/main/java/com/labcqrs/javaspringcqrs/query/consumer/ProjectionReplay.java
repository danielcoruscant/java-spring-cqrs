package com.labcqrs.javaspringcqrs.query.consumer;

import static org.springframework.data.mongodb.core.query.Criteria.where;
import static org.springframework.data.mongodb.core.query.Query.query;

import java.util.List;

import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Service;

import com.labcqrs.javaspringcqrs.common.delivery.PayloadCorrection;
import com.labcqrs.javaspringcqrs.common.delivery.ReplayRequest;
import com.labcqrs.javaspringcqrs.common.domain.event.EventType;

import lombok.RequiredArgsConstructor;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

/** Corrige ou reativa a primeira mensagem retida sem alterar sua posição na fila do produto. */
@Service
@RequiredArgsConstructor
public class ProjectionReplay {
    private final MongoTemplate mongo;
    private final ObjectMapper mapper;

    /** Substitui apenas o payload do envelope persistido e mantém a quarentena e os contadores. */
    public boolean correctPayload(PayloadCorrection request) {
        var eligible = eligibleHead(request.sourceId(), request.productKey(), request.replayVersion());
        if (eligible == null) {
            return false;
        }
        var entry = mongo.findOne(eligible, PendingProjection.class);
        if (entry == null || entry.message == null) {
            return false;
        }

        ObjectNode envelope;
        EventType type;
        try {
            if (!(mapper.readTree(entry.message) instanceof ObjectNode stored)
                    || !stored.path("eventType").isString()) {
                return false;
            }
            envelope = stored;
            type = EventType.valueOf(envelope.get("eventType").asString());
            var id = envelope.path("eventId");
            if (envelope.hasNonNull("eventId") && (!id.isIntegralNumber() || !id.canConvertToLong() || id.asLong() <= 0)) {
                return false;
            }
        } catch (JacksonException | IllegalArgumentException invalidEnvelope) {
            // Sem um envelope legível não é possível garantir a identidade e o tipo do evento.
            return false;
        }
        request.validateFor(type, envelope.get("payload"));
        envelope.set("payload", request.payload());
        eligible.addCriteria(where("message").is(entry.message));
        var correction = new Update().set("message", mapper.writeValueAsString(envelope)).inc("replayVersion", 1L);
        return mongo.updateFirst(eligible, correction, PendingProjection.class).getModifiedCount() == 1;
    }

    /** Retorna {@code true} somente se a primeira mensagem do produto foi liberada para uma nova tentativa. */
    public boolean requeue(ReplayRequest request) {
        var eligible = eligibleHead(request.sourceId(), request.productKey(), request.replayVersion());
        if (eligible == null) {
            return false;
        }
        return mongo.updateFirst(eligible, reset(), PendingProjection.class).getModifiedCount() == 1;
    }

    /** Libera versões em uma única operação. A escolha do menor offset continua em readyHeads. */
    public int requeueBatch(List<ReplayRequest> selection) {
        var versions = selection.stream()
                .map(item -> retained(item.sourceId(), item.productKey(), item.replayVersion())).toList();
        var eligible = query(new Criteria().orOperator(versions));
        return Math.toIntExact(mongo.updateMulti(eligible, reset(), PendingProjection.class).getModifiedCount());
    }

    private Update reset() {
        return new Update().set("attempts", 0).unset("deadLetteredAt").unset("lastError")
                .currentDate("nextAttemptAt").inc("replayVersion", 1L);
    }

    /** A escrita condicional impede que duas operações sobre a mesma versão tenham efeito. */
    private Query eligibleHead(String sourceId, String productKey, long version) {
        var first = query(where("productKey").is(productKey)).with(Sort.by("offset")).limit(1);
        first.fields().include("_id");
        var head = mongo.findOne(first, PendingProjection.class);
        if (head == null || !head.id.equals(sourceId)) {
            return null;
        }
        return query(retained(sourceId, productKey, version));
    }

    private Criteria retained(String sourceId, String productKey, long version) {
        var eligible = where("_id").is(sourceId).and("productKey").is(productKey)
                .and("claim").is(null).andOperator(ProjectionQuarantine.awaitingReplay());
        // Mensagens anteriores ao controle de versão pertencem ao ciclo zero.
        if (version == 0) {
            eligible.orOperator(where("replayVersion").is(0L), where("replayVersion").exists(false));
        } else {
            eligible.and("replayVersion").is(version);
        }
        return eligible;
    }
}
