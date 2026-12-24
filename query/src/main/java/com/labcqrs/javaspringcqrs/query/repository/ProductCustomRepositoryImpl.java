package com.labcqrs.javaspringcqrs.query.repository;

import java.util.Objects;
import java.util.regex.Pattern;

import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;

import com.labcqrs.javaspringcqrs.query.domain.Product;

import lombok.AllArgsConstructor;

@AllArgsConstructor
public class ProductCustomRepositoryImpl implements ProductCustomRepository {

    private final MongoTemplate mongoTemplate;

    @Override
    public Iterable<Product> findByNameContaining(String name) {
        Pattern pattern = Pattern.compile(Pattern.quote(Objects.requireNonNull(name, "name")),
                Pattern.CASE_INSENSITIVE);
        Query query = Query.query(Criteria.where("name").regex(pattern));
        return mongoTemplate.find(query, Product.class);
    }

}
