package com.labcqrs.javaspringcqrs.command.domain;

/** Nota atribuída a um produto no modelo de escrita. */
public record Rating(int value) {
    /** Aceita apenas valores inteiros de 0 a 5, inclusive. */
    public Rating {
        if (value < 0 || value > 5) {
            throw new IllegalArgumentException("Rating must be between 0 and 5");
        }
    }
}
