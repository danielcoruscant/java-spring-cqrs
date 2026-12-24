package com.labcqrs.javaspringcqrs.query.repository;

import org.springframework.data.mongodb.repository.MongoRepository;
import org.springframework.stereotype.Repository;

import com.labcqrs.javaspringcqrs.query.domain.Product;

@Repository("queryProductRepository")
public interface ProductRepository extends MongoRepository<Product, Integer>, ProductCustomRepository {

}
