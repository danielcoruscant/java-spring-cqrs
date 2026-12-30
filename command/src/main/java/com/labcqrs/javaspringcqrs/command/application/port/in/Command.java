package com.labcqrs.javaspringcqrs.command.application.port.in;

import java.math.BigDecimal;

/** Operações aceitas pelo serviço de escrita antes da geração dos eventos de domínio. */
public sealed interface Command {
    /** Solicita um novo produto cujo ID será atribuído na persistência. */
    record CreateProduct(String name, String description, String imageUrl, BigDecimal value) implements Command {}

    /** Substitui os dados do produto identificado pelo ID. */
    record UpdateProduct(int id, String name, String description, String imageUrl, BigDecimal value) implements Command {}

    /** Solicita a remoção do produto e de suas avaliações. */
    record DeleteProduct(int id) implements Command {}

    /** Associa a nota de um usuário a um produto existente. */
    record CreateReview(int productId, String userName, int rating) implements Command {}
}
