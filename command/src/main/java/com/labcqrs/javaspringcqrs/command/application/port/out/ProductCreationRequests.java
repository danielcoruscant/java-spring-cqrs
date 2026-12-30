package com.labcqrs.javaspringcqrs.command.application.port.out;

import com.labcqrs.javaspringcqrs.command.domain.Product;

/** Registra a intenção de criar o produto na mesma transação da escrita e da outbox. */
public interface ProductCreationRequests {
    /**
     * Retorna true para a primeira criação e false para uma repetição equivalente.
     * @throws com.labcqrs.javaspringcqrs.command.application.IdempotencyConflictException se a chave já tiver outros dados
     */
    boolean reserve(String key, Product draft);
}
