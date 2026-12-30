package com.labcqrs.javaspringcqrs.command.domain;

/** Alterações de domínio que a outbox converte em mensagens para a projeção. */
public sealed interface ProductEvent {
    /** Fornece os dados iniciais do produto com o ID gerado. */
    record Created(Product product) implements ProductEvent {}

    /** Carrega os dados do produto após a alteração. */
    record Updated(Product product) implements ProductEvent {}

    /** Preserva o ID necessário para marcar a exclusão na projeção. */
    record Deleted(int productId) implements ProductEvent {}

    /** Carrega a avaliação persistida e sua referência ao produto. */
    record Reviewed(Review review) implements ProductEvent {}
}
