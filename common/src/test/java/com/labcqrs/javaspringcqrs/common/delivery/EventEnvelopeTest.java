package com.labcqrs.javaspringcqrs.common.delivery;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.math.BigDecimal;

import org.junit.jupiter.api.Test;

import com.labcqrs.javaspringcqrs.common.domain.event.CommandEvent;
import com.labcqrs.javaspringcqrs.common.domain.event.EventType;
import com.labcqrs.javaspringcqrs.common.domain.event.ProductEventPayload;
import com.labcqrs.javaspringcqrs.common.domain.event.ReviewEventPayload;

import tools.jackson.databind.json.JsonMapper;

class EventEnvelopeTest {
    private final JsonMapper mapper = JsonMapper.builder().build();

    @Test
    void preservesOriginalProductEnvelopeAndDecimalPrice() {
        var product = new ProductEventPayload(42, "Product", "Description", new BigDecimal("12.34"), "image");
        var event = new CommandEvent<>(9L, EventType.PRODUCT_UPDATED, product);
        var json = mapper.writeValueAsString(event);
        assertEquals(event, mapper.readValue(json,
                mapper.getTypeFactory().constructParametricType(CommandEvent.class, ProductEventPayload.class)));
    }

    @Test
    void preservesReviewProduct() {
        var review = new ReviewEventPayload(12, "User", 4, 42);
        var event = new CommandEvent<>(10L, EventType.REVIEW_CREATED, review);
        var json = mapper.writeValueAsString(event);
        CommandEvent<ReviewEventPayload> original = mapper.readValue(json,
                mapper.getTypeFactory().constructParametricType(CommandEvent.class, ReviewEventPayload.class));
        assertEquals(event, original);
        assertEquals(42, original.payload().productId());
    }
}
