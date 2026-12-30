package com.labcqrs.javaspringcqrs.query.repository;

import static org.springframework.data.mongodb.core.query.Criteria.where;
import static org.springframework.data.mongodb.core.query.Query.query;

import java.util.List;
import java.util.Optional;
import java.util.regex.Pattern;

import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.stereotype.Repository;

import com.labcqrs.javaspringcqrs.query.domain.Product;

import lombok.RequiredArgsConstructor;

/** Consulta os produtos visíveis na coleção de leitura do MongoDB. */
@Repository
@RequiredArgsConstructor
public class ProductRepository {
    private final MongoTemplate mongo;

    /** Lista as projeções ativas. */
    public List<Product> findAll() {
        return mongo.find(query(visible()), Product.class);
    }

    /** Retorna um resultado vazio para produtos ausentes ou excluídos. */
    public Optional<Product> findById(int id) {
        return Optional.ofNullable(mongo.findOne(query(visible().and("_id").is(id)), Product.class));
    }

    /** Busca um trecho literal do nome, ignorando diferenças de maiúsculas e minúsculas. */
    public List<Product> findByNameContaining(String name) {
        var pattern = Pattern.compile(Pattern.quote(name), Pattern.CASE_INSENSITIVE);
        return mongo.find(query(visible().and("name").regex(pattern)), Product.class);
    }

    /** Exclui os marcadores de remoção e aceita documentos sem o campo {@code deleted}. */
    private Criteria visible() {
        return where("deleted").ne(true);
    }
}
