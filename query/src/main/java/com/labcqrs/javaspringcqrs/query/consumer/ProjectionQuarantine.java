package com.labcqrs.javaspringcqrs.query.consumer;

import static org.springframework.data.mongodb.core.query.Criteria.where;
import static org.springframework.data.mongodb.core.query.Query.query;

import java.util.List;

import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.aggregation.Aggregation;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.stereotype.Service;

import com.labcqrs.javaspringcqrs.common.delivery.QuarantineSlice;
import com.labcqrs.javaspringcqrs.common.delivery.QuarantinedEvent;
import com.labcqrs.javaspringcqrs.common.delivery.ReplayRequest;

import lombok.RequiredArgsConstructor;

/** Consulta as mensagens que aguardam intervenção manual na inbox. */
@Service
@RequiredArgsConstructor
public class ProjectionQuarantine {
    private final MongoTemplate mongo;

    static Criteria awaitingReplay() {
        return where("deadLetteredAt").ne(null);
    }

    /** O cursor só determina a seleção. O worker continua ordenando por offset dentro do produto. */
    public List<ReplayRequest> candidates(Integer productId, String before) {
        var filter = awaitingReplay().and("claim").is(null);
        if (productId != null) {
            filter.and("productKey").is(productId.toString());
        }
        if (before != null) {
            filter.and("_id").lt(before);
        }
        var rows = query(filter).with(Sort.by(Sort.Direction.DESC, "_id")).limit(QuarantineSlice.MAX_SIZE);
        rows.fields().include("_id", "productKey", "replayVersion");
        return mongo.find(rows, PendingProjection.class).stream()
                .map(e -> new ReplayRequest("projection", e.id, e.productKey, e.replayVersion)).toList();
    }

    /**
     * Lista os metadados mais recentes, com filtro opcional por produto, sem carregar o conteúdo das
     * mensagens.
     */
    public QuarantineSlice fetch(Integer productId, int offset, int limit) {
        var filter = awaitingReplay();
        if (productId != null) {
            filter.and("productKey").is(productId.toString());
        }

        var rows = query(filter);
        long total = mongo.count(rows, PendingProjection.class);
        // Uma página já preenchida pela outbox só precisa do total. No MongoDB, limite zero buscaria tudo.
        if (limit == 0 || offset >= total) {
            return new QuarantineSlice(List.of(), total);
        }
        var pipeline = Aggregation.newAggregation(
                Aggregation.match(filter),
                Aggregation.project("_id", "productKey", "replayVersion", "deadLetteredAt", "attempts",
                        "lastError"),
                Aggregation.sort(Sort.Direction.DESC, "deadLetteredAt", "_id"),
                Aggregation.skip(offset), Aggregation.limit(limit));
        var content = mongo.aggregate(pipeline, PendingProjection.class, PendingProjection.class).getMappedResults().stream()
                .map(e -> new QuarantinedEvent("projection", e.id, e.productKey, e.replayVersion,
                        e.deadLetteredAt, e.attempts, e.lastError))
                .toList();
        return new QuarantineSlice(content, total);
    }
}
