package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.in.rest.request;

import java.util.Set;

import com.fasterxml.jackson.annotation.JsonCreator;

import tools.jackson.databind.JsonNode;

/** Exige seleção explícita para impedir que um corpo vazio ou um filtro incorreto libere toda a fila. */
public record BatchReplayRequest(Integer productId, String stage) {
    @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
    public static BatchReplayRequest fromJson(JsonNode body) {
        var product = body.path("productId");
        var all = body.path("all");
        var stage = body.path("stage");
        boolean single = product.isIntegralNumber() && product.canConvertToInt() && product.asInt() > 0;
        boolean global = all.isBoolean() && all.asBoolean();
        if (!body.isObject() || !Set.of("productId", "all", "stage").containsAll(body.propertyNames())
                || !(single && all.isMissingNode() || global && product.isMissingNode())
                || !stage.isMissingNode() && (!stage.isString() || !Set.of("outbox", "projection").contains(stage.asString()))) {
            throw new IllegalArgumentException("Expected productId or all=true and optional stage");
        }
        return new BatchReplayRequest(single ? product.asInt() : null, stage.isMissingNode() ? null : stage.asString());
    }
}
