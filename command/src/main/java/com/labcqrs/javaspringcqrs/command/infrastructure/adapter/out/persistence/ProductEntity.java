package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.persistence;

import java.math.BigDecimal;
import java.util.List;

import com.labcqrs.javaspringcqrs.command.domain.Product;

import jakarta.persistence.CascadeType;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.OneToMany;
import jakarta.persistence.Table;

/** Mapeia o produto no banco de escrita e propaga a remoção às avaliações associadas. */
@Entity
@Table(name = "products")
class ProductEntity {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    Integer id;
    @Column(nullable = false)
    String name;
    @Column(nullable = false)
    String description;
    String imageUrl;
    @Column(nullable = false)
    BigDecimal value;
    @OneToMany(mappedBy = "product", cascade = CascadeType.REMOVE)
    List<ReviewEntity> reviews;

    /** Copia os campos editáveis sem substituir o ID nem as avaliações. */
    void apply(Product product) {
        name = product.name();
        description = product.description();
        imageUrl = product.imageUrl();
        value = product.value();
    }

    /** Reconstrói o produto de domínio sem carregar a coleção de avaliações. */
    Product toDomain() {
        return new Product(id, name, description, imageUrl, value);
    }
}
