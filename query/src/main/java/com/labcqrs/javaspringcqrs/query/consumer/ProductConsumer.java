package com.labcqrs.javaspringcqrs.query.consumer;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import com.labcqrs.javaspringcqrs.common.domain.event.CommandEvent;
import com.labcqrs.javaspringcqrs.common.domain.event.ReviewEventPayload;
import com.labcqrs.javaspringcqrs.query.domain.Product;
import com.labcqrs.javaspringcqrs.query.domain.Review;
import com.labcqrs.javaspringcqrs.query.service.ProductQueryService;

import lombok.AllArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import tools.jackson.databind.ObjectMapper;

@Component
@AllArgsConstructor
@Slf4j
public class ProductConsumer {

    final private ProductQueryService productQueryService;

    @KafkaListener(topics = "tp-query")
    public void processProductMessage(CommandEvent<?> commandMessage) {
        switch (commandMessage.getEventType()) {
            case PRODUCT_CREATED -> {
                final var product = new ObjectMapper().convertValue(commandMessage.getPayload(), Product.class);
                productQueryService.save(product);
            }
            case PRODUCT_UPDATED -> {
                final var product = new ObjectMapper().convertValue(commandMessage.getPayload(), Product.class);
                productQueryService.update(product);
            }
            case PRODUCT_DELETED -> {
                final var productId = new ObjectMapper().convertValue(commandMessage.getPayload(), Integer.class);
                productQueryService.deleteById(productId);
            }
            case REVIEW_CREATED -> {
                final var reviewEvent = new ObjectMapper().convertValue(commandMessage.getPayload(), ReviewEventPayload.class);
                final var review = new ObjectMapper().convertValue(reviewEvent, Review.class);

                productQueryService.addReview(reviewEvent.productId(), review);
            }
            default -> {
                log.error("Unknown event type: {}", commandMessage.getEventType());
            }
        }
    }

}
