package com.labcqrs.javaspringcqrs.command.application.port.out;

import java.util.Optional;

import com.labcqrs.javaspringcqrs.command.domain.Product;
import com.labcqrs.javaspringcqrs.command.domain.Review;

/** Porta de persistência dos produtos e avaliações do modelo de escrita. */
public interface ProductStore {
    /** Busca o produto para alteração exclusiva até o fim da transação. */
    Optional<Product> findForUpdate(int id);

    /** Insere ou atualiza o produto e devolve o estado com o ID persistido. */
    Product save(Product product);

    /** Grava a avaliação e devolve o ID necessário para o evento. */
    Review addReview(Review review);

    /** Remove o produto identificado pelo comando. */
    void delete(int id);
}
