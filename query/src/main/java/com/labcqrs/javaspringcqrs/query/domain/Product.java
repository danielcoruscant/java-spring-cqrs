package com.labcqrs.javaspringcqrs.query.domain;

import java.math.BigDecimal;
import java.util.List;

import org.springframework.data.mongodb.core.mapping.Document;
import org.springframework.data.mongodb.core.mapping.Field;
import org.springframework.data.mongodb.core.mapping.FieldType;
import org.springframework.data.mongodb.core.mapping.MongoId;

import lombok.Builder;

/**
 * Representa o produto nas consultas. Os campos de controle {@code deleted} e {@code lastEventId} ficam no
 * documento MongoDB, fora da resposta da API.
 */
@Builder(toBuilder = true)
@Document(collection = "products")
public record Product(
        @MongoId Integer id,
        String name,
        String description,
        @Field(targetType = FieldType.DECIMAL128) BigDecimal value,
        String imageUrl,
        List<Review> reviews) {
    /** Usa uma lista imutável de avaliações, vazia quando o campo está ausente ou nulo. */
    public Product {
        reviews = reviews == null ? List.of() : List.copyOf(reviews);
    }
}
