package com.labcqrs.javaspringcqrs.query.service;

import static org.springframework.data.mongodb.core.query.Criteria.where;
import static org.springframework.data.mongodb.core.query.Query.query;

import java.util.List;

import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Service;

import com.labcqrs.javaspringcqrs.common.domain.event.ProductEventPayload;
import com.labcqrs.javaspringcqrs.common.domain.event.ReviewEventPayload;
import com.labcqrs.javaspringcqrs.query.domain.Product;
import com.labcqrs.javaspringcqrs.query.domain.Review;

import lombok.RequiredArgsConstructor;

/**
 * Aplica eventos à coleção de produtos. O campo {@code lastEventId} registra o último evento
 * numerado. O marcador {@code deleted} impede que uma reentrega recrie o produto.
 */
@Service
@RequiredArgsConstructor
public class ProductProjectionService {
    private final MongoTemplate mongo;

    /** Inicializa o produto e suas avaliações apenas se o ID ainda estiver livre. */
    public void create(Long eventId, ProductEventPayload product) {
        // Com setOnInsert, repetir a criação preserva até o marcador de exclusão.
        var insert = new Update().setOnInsert("name", product.name())
                .setOnInsert("description", product.description())
                .setOnInsert("imageUrl", product.imageUrl())
                .setOnInsert("value", product.value())
                .setOnInsert("reviews", List.of());
        if (eventId != null) {
            insert.setOnInsert("lastEventId", eventId);
        }
        mongo.upsert(query(where("_id").is(product.id())), insert, Product.class);
    }

    /** Atualiza os dados do produto sem substituir as avaliações já recebidas. */
    public void update(Long eventId, ProductEventPayload product) {
        apply(product.id(), eventId, new Update().set("name", product.name())
                .set("description", product.description())
                .set("imageUrl", product.imageUrl())
                .set("value", product.value()));
    }

    /** Evita inserir uma avaliação idêntica duas vezes, mesmo quando o evento não tem sequência. */
    public void addReview(Long eventId, ReviewEventPayload payload) {
        var review = new Review(payload.id().toString(), payload.userName(), payload.rating());
        apply(payload.productId(), eventId, new Update().addToSet("reviews", review));
    }

    /** Marca a exclusão e remove os dados do produto quando a sequência permite. */
    public void delete(Long eventId, int productId) {
        // Se a exclusão chegar antes da criação, o marcador já reserva o ID.
        var marker = new Update().setOnInsert("deleted", true);
        if (eventId != null) {
            marker.setOnInsert("lastEventId", eventId);
        }
        var result = mongo.upsert(query(where("_id").is(productId)), marker, Product.class);
        if (result.getUpsertedId() != null) {
            return;
        }
        // Se o documento já existia, a exclusão segue as mesmas regras das atualizações.
        apply(productId, eventId, new Update().set("deleted", true)
                .unset("name").unset("description").unset("imageUrl").set("value", null).unset("reviews"));
    }

    /**
     * Aplica a alteração a um produto ativo. Como o filtro aceita saltos na sequência, a outbox e a inbox
     * precisam preservar a ordem dos eventos de cada produto.
     *
     * @throws IllegalStateException se a consulta após a tentativa de escrita não encontrar a projeção
     */
    private void apply(int productId, Long eventId, Update change) {
        var filter = where("_id").is(productId).and("deleted").ne(true);
        // O documento legado ainda não possui o campo lastEventId.
        var legacy = where("lastEventId").exists(false);
        if (eventId == null) {
            // Sem sequência, a mensagem só pode alterar um documento ainda legado.
            filter.andOperator(legacy);
        } else {
            // Aceita o primeiro evento numerado ou um ID maior. IDs iguais indicam reentrega.
            filter.orOperator(legacy, where("lastEventId").lt(eventId));
            change.set("lastEventId", eventId);
        }

        // O MongoDB verifica o filtro e grava os dados e a sequência na mesma escrita atômica.
        var result = mongo.updateFirst(query(filter), change, Product.class);
        // Sem correspondência, consulta só o ID para distinguir evento ignorado de projeção ausente.
        if (result.getMatchedCount() == 0 && !mongo.exists(query(where("_id").is(productId)), Product.class)) {
            throw new IllegalStateException("Missing product projection " + productId);
        }
    }
}
