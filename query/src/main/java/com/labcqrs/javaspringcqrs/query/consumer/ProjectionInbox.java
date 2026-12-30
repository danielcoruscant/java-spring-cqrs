package com.labcqrs.javaspringcqrs.query.consumer;

import static org.springframework.data.mongodb.core.query.Criteria.where;
import static org.springframework.data.mongodb.core.query.Query.query;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.bson.Document;
import org.springframework.data.domain.Sort.Direction;
import org.springframework.data.mongodb.core.FindAndModifyOptions;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.aggregation.Aggregation;
import org.springframework.data.mongodb.core.index.Index;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import lombok.RequiredArgsConstructor;
import tools.jackson.databind.ObjectMapper;

/**
 * Guarda as mensagens do Kafka no MongoDB até a conclusão da projeção. Controla a ordem por produto e a
 * reserva temporária de cada mensagem.
 */
@Component
@RequiredArgsConstructor
class ProjectionInbox {
    private final MongoTemplate mongo;
    private final ObjectMapper mapper;

    /** Cria índices para selecionar a primeira mensagem de cada produto e consultar a quarentena. */
    void ensureIndex() {
        mongo.indexOps(PendingProjection.class).createIndex(
                new Index().on("productKey", Direction.ASC).on("offset", Direction.ASC));
        mongo.indexOps(PendingProjection.class).createIndex(
                new Index().on("deadLetteredAt", Direction.DESC).on("_id", Direction.DESC));
    }

    /** Persiste o registro por tópico, partição e offset antes que o consumidor confirme a leitura. */
    @KafkaListener(topics = "tp-query")
    void receive(ConsumerRecord<String, String> record) {
        String id = record.topic() + ":" + record.partition() + ":" + record.offset();
        String key = record.key() == null ? legacyKey(record.value(), id) : record.key();
        // Uma reentrega preserva tentativas, reserva e quarentena da mensagem pendente.
        mongo.upsert(query(where("_id").is(id)), new Update()
                .setOnInsert("productKey", key).setOnInsert("offset", record.offset())
                .setOnInsert("message", record.value()).setOnInsert("nextAttemptAt", Instant.now())
                .setOnInsert("attempts", 0).setOnInsert("dltFailures", 0), PendingProjection.class);
    }

    /** Extrai o ID do produto quando o produtor antigo omitiu a chave Kafka. */
    private String legacyKey(String message, String fallback) {
        try {
            return ProductConsumer.productKey(mapper.readTree(message).get("payload"));
        } catch (RuntimeException invalid) {
            // Uma mensagem sem produto identificável fica isolada pela própria posição no Kafka.
            return fallback;
        }
    }

    /** Seleciona até 100 mensagens prontas, considerando apenas o menor offset de cada produto. */
    List<String> readyHeads(Instant now) {
        // Agrupar antes de filtrar impede que uma mensagem em espera ou em quarentena seja ultrapassada.
        var pipeline = Aggregation.newAggregation(
                Aggregation.sort(Direction.ASC, "productKey", "offset"),
                Aggregation.group("productKey").first("_id").as("head")
                        .first("nextAttemptAt").as("due"),
                Aggregation.match(where("due").lte(now)),
                Aggregation.sort(Direction.ASC, "due"),
                Aggregation.limit(100));
        return mongo.aggregate(pipeline, "projection_inbox", Document.class).getMappedResults()
                .stream().map(row -> row.getString("head")).toList();
    }

    /**
     * Reserva a mensagem por 90 segundos em uma operação atômica. Retorna {@code null} se ela deixou de estar
     * disponível.
     */
    PendingProjection claim(String id, Instant now) {
        var eligible = query(where("_id").is(id).and("nextAttemptAt").lte(now)
                .and("deadLetteredAt").is(null).and("pendingDlt").is(null));
        var lease = new Update().set("claim", UUID.randomUUID().toString()).set("nextAttemptAt", now.plusSeconds(90));
        return mongo.findAndModify(eligible, lease, FindAndModifyOptions.options().returnNew(true),
                PendingProjection.class);
    }

    /** Remove a mensagem concluída se a reserva ainda pertence a este processamento. */
    void complete(PendingProjection entry) {
        mongo.remove(owned(entry), PendingProjection.class);
    }

    /** Libera a reserva e salva os contadores, a próxima tentativa e o estado da quarentena. */
    void release(PendingProjection entry) {
        var update = new Update().unset("claim").set("attempts", entry.attempts)
                .set("dltFailures", entry.dltFailures).set("lastError", entry.lastError)
                .set("nextAttemptAt", entry.nextAttemptAt).set("deadLetteredAt", entry.deadLetteredAt)
                .set("pendingDlt", entry.pendingDlt);
        mongo.updateFirst(owned(entry), update, PendingProjection.class);
    }

    /** Confere o identificador da reserva para impedir que uma instância atrasada sobrescreva uma nova reserva. */
    private Query owned(PendingProjection entry) {
        return query(where("_id").is(entry.id).and("claim").is(entry.claim));
    }
}
