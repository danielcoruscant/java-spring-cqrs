package com.labcqrs.javaspringcqrs.command.application.port.in.command;

/** Associa a nota de um usuário a um produto existente. */
public record CreateReview(int productId, String userName, int rating) implements Command {}
