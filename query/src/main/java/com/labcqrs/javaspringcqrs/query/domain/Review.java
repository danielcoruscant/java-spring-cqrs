package com.labcqrs.javaspringcqrs.query.domain;

import lombok.Builder;

@Builder
public record Review(String id, String userName, Integer rating) {
    public Review {
        if (rating < 0 || rating > 5) {
            throw new IllegalArgumentException("Rating must be between 0 and 5");
        }
    }
}
