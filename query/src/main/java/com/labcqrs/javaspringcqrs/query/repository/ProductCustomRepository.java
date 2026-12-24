package com.labcqrs.javaspringcqrs.query.repository;

import com.labcqrs.javaspringcqrs.query.domain.Product;

public interface ProductCustomRepository {

    Iterable<Product> findByNameContaining(String name);

}
