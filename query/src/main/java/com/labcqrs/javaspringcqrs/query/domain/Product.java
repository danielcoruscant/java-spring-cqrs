package com.labcqrs.javaspringcqrs.query.domain;

import java.math.BigDecimal;
import java.util.List;

import org.springframework.data.mongodb.core.mapping.Document;
import org.springframework.data.mongodb.core.mapping.MongoId;

import lombok.Builder;

@Builder(toBuilder = true)
@Document(collection = "products")
public record Product(
        @MongoId Integer id,
        String name,
        String description,
        BigDecimal value,
        String imageUrl,
        List<Review> reviews) {
    public Product {
        reviews = reviews == null ? List.of() : List.copyOf(reviews);
    }
}
