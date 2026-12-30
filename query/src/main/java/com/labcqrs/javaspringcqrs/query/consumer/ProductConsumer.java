package com.labcqrs.javaspringcqrs.query.consumer;

import org.springframework.stereotype.Component;

import com.labcqrs.javaspringcqrs.common.domain.event.CommandEvent;
import com.labcqrs.javaspringcqrs.common.domain.event.ProductEventPayload;
import com.labcqrs.javaspringcqrs.common.domain.event.ReviewEventPayload;
import com.labcqrs.javaspringcqrs.query.service.ProductProjectionService;

import lombok.RequiredArgsConstructor;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/** Interpreta a mensagem armazenada na inbox e encaminha cada tipo de evento à projeção de produtos. */
@Component
@RequiredArgsConstructor
public class ProductConsumer {
    private final ProductProjectionService projections;
    private final ObjectMapper mapper;

    /**
     * Valida a chave antes de converter o conteúdo. Falhas de leitura ou de projeção voltam ao worker para
     * nova tentativa.
     */
    public void processProductMessage(String key, String message) {
        var eventType = mapper.getTypeFactory().constructParametricType(CommandEvent.class, JsonNode.class);
        CommandEvent<JsonNode> event = mapper.readValue(message, eventType);
        var payload = event.payload();
        // A chave define a ordem de processamento e precisa identificar o mesmo produto do evento.
        if (!key.equals(productKey(payload))) {
            throw new IllegalArgumentException("Kafka key and product ID differ");
        }
        var id = event.eventId();
        switch (event.eventType()) {
            case PRODUCT_CREATED -> projections.create(id, mapper.treeToValue(payload, ProductEventPayload.class));
            case PRODUCT_UPDATED -> projections.update(id, mapper.treeToValue(payload, ProductEventPayload.class));
            case PRODUCT_DELETED -> projections.delete(id, mapper.treeToValue(payload, Integer.class));
            case REVIEW_CREATED -> projections.addReview(id, mapper.treeToValue(payload, ReviewEventPayload.class));
        }
    }

    /**
     * Lê o ID numérico da exclusão, o {@code productId} da avaliação ou o {@code id} do produto. Rejeita IDs
     * ausentes ou não inteiros.
     */
    static String productKey(JsonNode payload) {
        var id = payload.isNumber() ? payload
                : payload.has("productId") ? payload.get("productId") : payload.get("id");
        if (id == null || !id.isIntegralNumber()) {
            throw new IllegalArgumentException("Missing product ID");
        }
        return Integer.toString(id.asInt());
    }
}
