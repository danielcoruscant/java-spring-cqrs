package com.labcqrs.javaspringcqrs.query.consumer;

import static org.springframework.data.mongodb.core.query.Criteria.where;
import static org.springframework.data.mongodb.core.query.Query.query;

import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Service;

import com.labcqrs.javaspringcqrs.common.delivery.ReplayRequest;

import lombok.RequiredArgsConstructor;

/** Reativa uma mensagem em quarentena sem alterar sua posição na fila do produto. */
@Service
@RequiredArgsConstructor
public class ProjectionReplay {
    private final MongoTemplate mongo;

    /** Retorna {@code true} somente se a primeira mensagem do produto foi liberada para uma nova tentativa. */
    public boolean requeue(ReplayRequest request) {
        var first = query(where("productKey").is(request.productKey())).with(Sort.by("offset")).limit(1);
        first.fields().include("_id");
        var head = mongo.findOne(first, PendingProjection.class);
        if (head == null || !head.id.equals(request.sourceId())) {
            return false;
        }

        // A escrita exige a mesma quarentena e nenhuma reserva ativa para evitar liberações concorrentes.
        var eligible = where("_id").is(head.id).and("productKey").is(request.productKey())
                .and("claim").is(null).andOperator(ProjectionQuarantine.awaitingReplay());
        // Mensagens anteriores ao controle de versão pertencem ao ciclo zero.
        if (request.replayVersion() == 0) {
            eligible.orOperator(where("replayVersion").is(0L), where("replayVersion").exists(false));
        } else {
            eligible.and("replayVersion").is(request.replayVersion());
        }
        // Incrementar a versão impede que uma solicitação repetida libere uma quarentena futura.
        var reset = new Update().set("attempts", 0).set("dltFailures", 0)
                .unset("deadLetteredAt").unset("pendingDlt").unset("lastError").currentDate("nextAttemptAt")
                .inc("replayVersion", 1L);
        return mongo.updateFirst(query(eligible), reset, PendingProjection.class).getModifiedCount() == 1;
    }
}
