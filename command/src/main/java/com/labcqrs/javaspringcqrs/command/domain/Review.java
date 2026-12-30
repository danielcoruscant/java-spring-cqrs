package com.labcqrs.javaspringcqrs.command.domain;

/** Avaliação de um produto que recebe um ID próprio ao ser persistida. */
public record Review(Integer id, Integer productId, String userName, Rating rating) {
    /** Exige identificação do produto, nome de usuário preenchido e nota. */
    public Review {
        if (productId == null || userName == null || userName.isBlank() || rating == null) {
            throw new IllegalArgumentException("A review requires a product, a user and a rating");
        }
    }
}
