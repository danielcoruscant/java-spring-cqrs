package com.labcqrs.javaspringcqrs.common.delivery;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.math.BigDecimal;

import org.junit.jupiter.api.Test;

import com.labcqrs.javaspringcqrs.common.domain.event.CommandEvent;
import com.labcqrs.javaspringcqrs.common.domain.event.EventType;
import com.labcqrs.javaspringcqrs.common.domain.event.ProductEventPayload;
import com.labcqrs.javaspringcqrs.common.domain.event.ReviewEventPayload;

import tools.jackson.databind.json.JsonMapper;

class DeadLetterTest {
    private final JsonMapper mapper = JsonMapper.builder().build();

    @Test
    void preservesOriginalProductEnvelopeAndDecimalPrice() {
        var product = new ProductEventPayload(42, "Product", "Description", new BigDecimal("12.34"), "image");
        var event = new CommandEvent<>(9L, EventType.PRODUCT_UPDATED, product);
        var letter = new DeadLetter("outbox", "9", "42", 5, "TimeoutException", mapper.writeValueAsString(event), 0L);

        var decoded = mapper.readValue(mapper.writeValueAsString(letter), DeadLetter.class);
        assertEquals(letter, decoded);
        assertEquals(event, mapper.readValue(decoded.originalMessage(),
                mapper.getTypeFactory().constructParametricType(CommandEvent.class, ProductEventPayload.class)));
    }

    @Test
    void preservesReviewProductAndKafkaPosition() {
        var review = new ReviewEventPayload(12, "User", 4, 42);
        var event = new CommandEvent<>(10L, EventType.REVIEW_CREATED, review);
        var letter = new DeadLetter("projection", "tp-query:1:82", "42", 5,
                "IllegalStateException", mapper.writeValueAsString(event), 0L);

        var decoded = mapper.readValue(mapper.writeValueAsString(letter), DeadLetter.class);
        assertEquals("tp-query:1:82", decoded.sourceId());
        CommandEvent<ReviewEventPayload> original = mapper.readValue(decoded.originalMessage(),
                mapper.getTypeFactory().constructParametricType(CommandEvent.class, ReviewEventPayload.class));
        assertEquals(event, original);
        assertEquals(decoded.productKey(), original.payload().productId().toString());
    }
}
