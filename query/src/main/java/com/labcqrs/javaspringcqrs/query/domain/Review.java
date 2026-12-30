package com.labcqrs.javaspringcqrs.query.domain;

import lombok.Builder;

/** Avaliação incorporada à projeção do produto, com o identificador em formato de texto. */
@Builder
public record Review(String id, String userName, Integer rating) {
    /** Rejeita notas fora do intervalo de 0 a 5 antes de atualizar a projeção. */
    public Review {
        if (rating < 0 || rating > 5) {
            throw new IllegalArgumentException("Rating must be between 0 and 5");
        }
    }
}
