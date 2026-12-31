package com.labcqrs.javaspringcqrs.command.application.exception;

/** Uma troca de estratégia não pode ultrapassar a entrega anterior do mesmo produto. */
public final class PublicationPendingException extends RuntimeException {
    public PublicationPendingException(int productId) {
        super("Pending publication by another strategy for product " + productId);
    }
}
