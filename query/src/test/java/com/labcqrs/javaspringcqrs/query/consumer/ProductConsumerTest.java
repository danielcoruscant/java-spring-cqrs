package com.labcqrs.javaspringcqrs.query.consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;

import com.labcqrs.javaspringcqrs.common.domain.event.CommandEvent;
import com.labcqrs.javaspringcqrs.common.domain.event.EventType;
import com.labcqrs.javaspringcqrs.query.domain.Product;
import com.labcqrs.javaspringcqrs.query.domain.Review;
import com.labcqrs.javaspringcqrs.query.service.ProductQueryService;

class ProductConsumerTest {

    private final ProductQueryService service = mock(ProductQueryService.class);
    private final ProductConsumer consumer = new ProductConsumer(service);

    @ParameterizedTest
    @ValueSource(strings = { "", ",\"reviews\":null" })
    void consumesSerializedCreatedEventWithoutReviews(String reviews) {
        String json = """
                {"eventType":"PRODUCT_CREATED","payload":{"id":1,"name":"Product",\
                "description":"Description","value":12.50,"imageUrl":"image"%s}}
                """.formatted(reviews);
        var deserializer = new JacksonJsonDeserializer<>(CommandEvent.class);
        CommandEvent<?> event = deserializer.deserialize("tp-query", json.getBytes(StandardCharsets.UTF_8));

        consumer.processProductMessage(event);

        verify(service).save(new Product(1, "Product", "Description", new BigDecimal("12.5"), "image", List.of()));
        verify(service, never()).update(any());
        deserializer.close();
    }

    @Test
    void consumesUpdatedEventWithoutReviews() {
        var payload = Map.of("id", 1, "name", "Updated", "description", "Description",
                "value", new BigDecimal("12.50"), "imageUrl", "image");

        consumer.processProductMessage(new CommandEvent<>(EventType.PRODUCT_UPDATED, payload));

        verify(service).update(new Product(1, "Updated", "Description", new BigDecimal("12.50"), "image", List.of()));
        verify(service, never()).save(any());
    }

    @Test
    void consumesReviewEventUsingProductId() {
        String json = """
                {"eventType":"REVIEW_CREATED","payload":{"id":7,"userName":"User",\
                "rating":5,"productId":42}}
                """;
        var deserializer = new JacksonJsonDeserializer<>(CommandEvent.class);
        CommandEvent<?> event = deserializer.deserialize("tp-query", json.getBytes(StandardCharsets.UTF_8));

        consumer.processProductMessage(event);

        verify(service).addReview(42, new Review("7", "User", 5));
        deserializer.close();
    }

    @Test
    void retainsDefensiveCopyAndRejectsNullReview() {
        var reviews = new ArrayList<>(List.of(new Review("1", "User", 5)));
        var product = new Product(1, "Product", "Description", BigDecimal.ONE, "image", reviews);
        reviews.clear();

        assertEquals(1, product.reviews().size());
        assertThrows(UnsupportedOperationException.class, () -> product.reviews().clear());
        assertThrows(NullPointerException.class,
                () -> new Product(1, "Product", "Description", BigDecimal.ONE, "image",
                        Arrays.asList((Review) null)));
        verifyNoInteractions(service);
    }
}
