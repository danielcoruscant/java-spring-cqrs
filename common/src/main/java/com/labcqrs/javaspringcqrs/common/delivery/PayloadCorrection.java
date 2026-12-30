package com.labcqrs.javaspringcqrs.common.delivery;

import java.util.Set;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.labcqrs.javaspringcqrs.common.domain.event.EventType;

import tools.jackson.databind.JsonNode;

/** Substituição completa do payload. A identidade e a versão vêm da listagem de quarentena. */
public record PayloadCorrection(String stage, String sourceId, String productKey, Long replayVersion,
                                JsonNode payload) {
    private static final Set<String> FIELDS = Set.of("stage", "sourceId", "productKey", "replayVersion", "payload");
    private static final Set<String> PRODUCT = Set.of("id", "name", "description", "imageUrl", "value");
    private static final Set<String> REVIEW = Set.of("id", "productId", "userName", "rating");

    public PayloadCorrection {
        // A versão é obrigatória e deve admitir os incrementos da edição e da liberação.
        if (replayVersion == null || replayVersion >= Long.MAX_VALUE - 1 || payload == null
                || (!payload.isObject() && !payload.isIntegralNumber())) {
            throw new IllegalArgumentException("Invalid correction");
        }
        ReplayRequest.validateIdentity(stage, sourceId, productKey, replayVersion);
        if (!productKey.matches("[1-9][0-9]{0,9}") || Long.parseLong(productKey) > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("Expected a numeric product key");
        }
    }

    /** Impede coerções de versão e rejeita tentativas de substituir o envelope. */
    @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
    public static PayloadCorrection fromJson(JsonNode body) {
        var version = body.path("replayVersion");
        if (!FIELDS.containsAll(body.propertyNames()) || !version.isIntegralNumber() || !version.canConvertToLong()
                || !body.path("sourceId").isString() || !body.path("productKey").isString()) {
            throw new IllegalArgumentException("Expected replay identity, version and payload");
        }
        return new PayloadCorrection(body.path("stage").asString(""), body.get("sourceId").asString(),
                body.get("productKey").asString(), version.asLong(), body.get("payload"));
    }

    /** Identidade a enviar ao reprocessamento depois que a correção for confirmada. */
    public ReplayRequest nextReplay() {
        return new ReplayRequest(stage, sourceId, productKey, replayVersion + 1);
    }

    /** O tipo vem do evento retido. A correção não pode trocar o produto ou uma avaliação identificável. */
    public void validateFor(EventType type, JsonNode original) {
        boolean valid = switch (type) {
            case PRODUCT_CREATED, PRODUCT_UPDATED -> payload.isObject()
                    && PRODUCT.containsAll(payload.propertyNames()) && matchesProduct(payload.path("id"))
                    && filled("name") && filled("description") && payload.path("value").isNumber()
                    && (type == EventType.PRODUCT_CREATED ? filled("imageUrl")
                            : !payload.hasNonNull("imageUrl") || payload.get("imageUrl").isString());
            case REVIEW_CREATED -> validReview(original);
            case PRODUCT_DELETED -> matchesProduct(payload);
        };
        if (!valid) {
            throw new InvalidPayloadCorrectionException("Payload incompatible with retained event");
        }
    }

    private boolean validReview(JsonNode original) {
        var id = payload.path("id");
        var rating = payload.path("rating");
        if (!payload.isObject() || !REVIEW.containsAll(payload.propertyNames())
                || !matchesProduct(payload.path("productId")) || !filled("userName")
                || !id.isIntegralNumber() || !id.canConvertToInt() || id.asInt() <= 0
                || !rating.isIntegralNumber() || !rating.canConvertToInt() || rating.asInt() < 0 || rating.asInt() > 5) {
            return false;
        }
        // Uma avaliação legada também pode ter o ID representado como texto.
        if (original == null || !original.hasNonNull("id")) {
            return true;
        }
        var previous = original.get("id").asString("");
        return !previous.matches("[1-9][0-9]*") || previous.equals(id.asString());
    }

    private boolean matchesProduct(JsonNode id) {
        return id.isIntegralNumber() && id.canConvertToInt() && id.asInt() == Integer.parseInt(productKey);
    }

    private boolean filled(String field) {
        var value = payload.path(field);
        return value.isString() && !value.asString().isBlank();
    }
}
