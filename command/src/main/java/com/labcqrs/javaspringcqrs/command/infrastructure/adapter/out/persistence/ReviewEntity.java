package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.persistence;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.ManyToOne;
import jakarta.persistence.Table;

/** Mapeia a avaliação no banco de escrita, com ID próprio e vínculo obrigatório ao produto. */
@Entity
@Table(name = "reviews")
class ReviewEntity {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    Integer id;
    @Column(nullable = false)
    String userName;
    @Column(nullable = false)
    Integer rating;
    @ManyToOne
    @JoinColumn(name = "product_id", nullable = false)
    ProductEntity product;
}
