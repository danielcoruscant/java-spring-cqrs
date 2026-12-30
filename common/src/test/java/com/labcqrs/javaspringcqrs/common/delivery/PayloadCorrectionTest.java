package com.labcqrs.javaspringcqrs.common.delivery;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;

import org.junit.jupiter.api.Test;

import com.labcqrs.javaspringcqrs.common.domain.event.EventType;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

class PayloadCorrectionTest {
    private final JsonMapper mapper = JsonMapper.builder().build();

    @Test
    void requiresAnExplicitIntegerVersionAndForbidsEnvelopeChanges() {
        String body = """
                {"stage":"outbox","sourceId":"9","productKey":"42","replayVersion":0,"payload":42}
                """;
        var correction = mapper.readValue(body, PayloadCorrection.class);
        assertEquals(correction, mapper.readValue(mapper.writeValueAsString(correction), PayloadCorrection.class));
        assertEquals(new ReplayRequest("outbox", "9", "42", 1L), correction.nextReplay());
        correction.validateFor(EventType.PRODUCT_DELETED, null);
        for (var invalid : List.of(body.replace("\"replayVersion\":0,", ""), body.replace(":0,", ":0.9,"),
                body.replace(":0,", ":-1,"), body.replace(":0,", ":null,"), body.replace("outbox", "other"),
                body.replace("\"9\"", "\"-1\""), body.replace("\"42\"", "\"0\""),
                body.replace(":42}", ":null}"), body.replace(":42}", ":42,\"eventId\":10}"),
                body.replace(":42}", ":42,\"eventType\":\"REVIEW_CREATED\"}"))) {
            assertThrows(JacksonException.class, () -> mapper.readValue(invalid, PayloadCorrection.class));
        }
        assertThrows(InvalidPayloadCorrectionException.class, () -> correction("41").validateFor(EventType.PRODUCT_DELETED, null));
    }

    @Test
    void validatesFullProductPayloadForStoredEventType() {
        String product = """
                {"id":42,"name":"Cup","description":"Ceramic","value":15.25,"imageUrl":"image"}
                """;
        correction(product).validateFor(EventType.PRODUCT_CREATED, null);
        var noImage = correction(product.replace("\"image\"", "null"));
        noImage.validateFor(EventType.PRODUCT_UPDATED, null);
        assertThrows(InvalidPayloadCorrectionException.class, () -> noImage.validateFor(EventType.PRODUCT_CREATED, null));
        for (var invalid : List.of(product.replace("42", "41"), product.replace("42", "4294967338"),
                product.replace("42", "42.5"), product.replace("Cup", "  "), product.replace("Ceramic", ""),
                product.replace("15.25", "\"15.25\""), product.replace("}", ",\"productId\":42}"))) {
            assertThrows(InvalidPayloadCorrectionException.class,
                    () -> correction(invalid).validateFor(EventType.PRODUCT_CREATED, null));
        }
    }

    @Test
    void correctsRatingWithoutRedirectingAReview() {
        String review = """
                {"id":8,"productId":42,"userName":"Ana","rating":5}
                """;
        var original = mapper.readTree(review.replace(":5}", ":9}"));
        correction(review).validateFor(EventType.REVIEW_CREATED, original);
        for (var invalid : List.of(review.replace(":8,", ":7,"), review.replace(":42,", ":43,"),
                review.replace("Ana", ""), review.replace(":5}", ":6}"), review.replace(":5}", ":-1}"),
                review.replace(":5}", ":4.2}"), review.replace(":5}", ":4294967296}"))) {
            assertThrows(InvalidPayloadCorrectionException.class,
                    () -> correction(invalid).validateFor(EventType.REVIEW_CREATED, original));
        }
    }

    private PayloadCorrection correction(String json) {
        return new PayloadCorrection("projection", "tp-query:0:9", "42", 3L, mapper.readTree(json));
    }
}
