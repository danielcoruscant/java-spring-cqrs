package com.labcqrs.javaspringcqrs.command.domain;

import java.math.BigDecimal;

/** Produto do modelo de escrita. Cada alteração produz uma nova instância com a mesma identidade. */
public record Product(Integer id, String name, String description, String imageUrl, BigDecimal value) {

    /** Exige nome e descrição preenchidos e um valor informado. */
    public Product {
        if (name == null || name.isBlank() || description == null || description.isBlank() || value == null) {
            throw new IllegalArgumentException("Name, description and value are required");
        }
    }

    /** Exige uma URL de imagem na criação e deixa o ID para a persistência. */
    public static Product create(String name, String description, String imageUrl, BigDecimal value) {
        if (imageUrl == null || imageUrl.isBlank()) {
            throw new IllegalArgumentException("Image URL is required");
        }
        return new Product(null, name, description, imageUrl, value);
    }

    /** Mantém o ID ao substituir os dados e permite omitir a imagem. */
    public Product update(String name, String description, String imageUrl, BigDecimal value) {
        return new Product(id, name, description, imageUrl, value);
    }

    /** Vincula uma nova avaliação ao ID deste produto. */
    public Review review(String userName, Rating rating) {
        return new Review(null, id, userName, rating);
    }
}
