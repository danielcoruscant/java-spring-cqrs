package com.labcqrs.javaspringcqrs.command.handler;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import com.labcqrs.javaspringcqrs.command.domain.Review;
import com.labcqrs.javaspringcqrs.command.domain.dto.CreateReviewCommand;
import com.labcqrs.javaspringcqrs.command.repository.ProductRepository;
import com.labcqrs.javaspringcqrs.command.repository.ReviewRepository;
import com.labcqrs.javaspringcqrs.common.domain.event.CommandEvent;
import com.labcqrs.javaspringcqrs.common.domain.event.EventType;
import com.labcqrs.javaspringcqrs.common.domain.event.ReviewEventPayload;

import lombok.AllArgsConstructor;

@Component
@AllArgsConstructor
public class CreateReviewCommandHandler implements CommandHandler<CreateReviewCommand> {

    private final ReviewRepository reviewRepository;

    private final ProductRepository productRepository;

    private final KafkaTemplate<String, CommandEvent<?>> kafkaTemplate;

    @Override
    @Transactional
    public void handle(CreateReviewCommand command) {
        final var product = productRepository.findById(command.getProductId())
                .orElseThrow(() -> new IllegalArgumentException("Product not found"));

        final var review = Review.builder()
                .id(null)
                .userName(command.getUserName())
                .rating(command.getRating())
                .product(product)
                .build();

        reviewRepository.save(review);

        final var reviewEventPayload = new ReviewEventPayload(
                review.getId(),
                review.getUserName(),
                review.getRating(),
                product.getId());

        kafkaTemplate.send("tp-query", new CommandEvent<>(EventType.REVIEW_CREATED,
                reviewEventPayload));
    }

}
