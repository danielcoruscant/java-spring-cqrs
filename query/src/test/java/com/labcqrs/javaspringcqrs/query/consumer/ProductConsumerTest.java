package com.labcqrs.javaspringcqrs.query.consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.labcqrs.javaspringcqrs.common.domain.event.ProductEventPayload;
import com.labcqrs.javaspringcqrs.common.domain.event.ReviewEventPayload;
import com.labcqrs.javaspringcqrs.query.domain.Product;
import com.labcqrs.javaspringcqrs.query.domain.Review;
import com.labcqrs.javaspringcqrs.query.service.ProductProjectionService;

import tools.jackson.databind.json.JsonMapper;

class ProductConsumerTest {
    private final ProductProjectionService service = mock(ProductProjectionService.class);
    private final ProductConsumer consumer = new ProductConsumer(service, JsonMapper.builder().build());

    @ParameterizedTest
    @ValueSource(strings = { "", ",\"reviews\":null" })
    void acceptsLegacyProduct(String reviews) {
        consumer.processProductMessage("1", """
                {"eventType":"PRODUCT_CREATED","payload":{"id":1,"name":"Product",
                "description":"Description","value":12.50,"imageUrl":"image"%s}}
                """.formatted(reviews));
        verify(service).create(null, new ProductEventPayload(1, "Product", "Description",
                new BigDecimal("12.5"), "image"));
    }

    @Test
    void propagatesSequenceAndProductId() {
        consumer.processProductMessage("42", """
                {"eventId":31,"eventType":"PRODUCT_UPDATED","payload":{"id":42,"name":"Updated",
                "description":"Description","value":12.5,"imageUrl":"image"}}
                """);
        consumer.processProductMessage("42", """
                {"eventId":32,"eventType":"REVIEW_CREATED","payload":{"id":7,"userName":"User",
                "rating":5,"productId":42}}
                """);
        consumer.processProductMessage("42", """
                {"eventId":33,"eventType":"PRODUCT_DELETED","payload":42}
                """);
        verify(service).update(31L, new ProductEventPayload(42, "Updated", "Description",
                new BigDecimal("12.5"), "image"));
        verify(service).addReview(32L, new ReviewEventPayload(7, "User", 5, 42));
        verify(service).delete(33L, 42);
    }

    @Test
    void neverAppliesAnEventUnderAnotherProductsKey() {
        assertThrows(IllegalArgumentException.class, () -> consumer.processProductMessage("2", """
                {"eventId":33,"eventType":"PRODUCT_DELETED","payload":42}
                """));
        assertThrows(IllegalArgumentException.class, () -> consumer.processProductMessage("2", """
                {"eventId":34,"eventType":"PRODUCT_CREATED","payload":{}}
                """));
        verifyNoInteractions(service);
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
