package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.persistence;

import java.util.Optional;

import org.springframework.stereotype.Repository;

import com.labcqrs.javaspringcqrs.command.application.port.out.ProductStore;
import com.labcqrs.javaspringcqrs.command.domain.Product;
import com.labcqrs.javaspringcqrs.command.domain.Review;

import jakarta.persistence.EntityManager;
import jakarta.persistence.LockModeType;
import lombok.RequiredArgsConstructor;

/** Persiste produtos e avaliações via JPA na transação do comando. */
@Repository
@RequiredArgsConstructor
class JpaProductStore implements ProductStore {
    private final EntityManager entities;

    /**
     * Obtém um bloqueio de escrita antes de gerar a sequência da outbox para serializar comandos do mesmo
     * produto.
     */
    @Override
    public Optional<Product> findForUpdate(int id) {
        return Optional.ofNullable(entities.find(ProductEntity.class, id, LockModeType.PESSIMISTIC_WRITE))
                .map(entity -> entity.toDomain());
    }

    /** Insere produtos sem ID e copia os demais para a entidade já gerenciada pelo JPA. */
    @Override
    public Product save(Product product) {
        var entity = product.id() == null ? new ProductEntity() : entities.find(ProductEntity.class, product.id());
        entity.apply(product);
        if (product.id() == null) {
            entities.persist(entity);
        }
        return entity.toDomain();
    }

    /** Associa a avaliação à referência do produto e devolve o ID gerado para ela. */
    @Override
    public Review addReview(Review review) {
        var entity = new ReviewEntity();
        entity.product = entities.getReference(ProductEntity.class, review.productId());
        entity.userName = review.userName();
        entity.rating = review.rating().value();
        entities.persist(entity);
        return new Review(entity.id, review.productId(), review.userName(), review.rating());
    }

    /** Remove o produto e aciona a exclusão em cascata das avaliações. */
    @Override
    public void delete(int id) {
        entities.remove(entities.getReference(ProductEntity.class, id));
    }
}
