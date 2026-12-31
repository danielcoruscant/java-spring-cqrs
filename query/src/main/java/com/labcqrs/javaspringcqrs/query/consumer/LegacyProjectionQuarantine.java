package com.labcqrs.javaspringcqrs.query.consumer;

import java.util.List;

import org.bson.Document;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.stereotype.Component;

import lombok.RequiredArgsConstructor;

/** Converte pendências antigas sem desserializar o payload nem depender dos tipos Java legados. */
@Component
@RequiredArgsConstructor
public class LegacyProjectionQuarantine {
    private final MongoTemplate mongo;

    public void migrate() {
        var legacy = new Document("$or", List.of(
                new Document("pendingDlt", new Document("$ne", null)),
                new Document("dltFailures", new Document("$gt", 0))));
        var since = new Document("$ifNull", List.of("$deadLetteredAt", "$pendingDlt.since", "$$NOW"));
        mongo.getCollection("projection_inbox").updateMany(legacy, List.of(
                new Document("$set", new Document("deadLetteredAt", since).append("nextAttemptAt", null)),
                new Document("$unset", List.of("pendingDlt", "dltFailures", "claim"))));
    }
}
