package com.labcqrs.javaspringcqrs.query.service;

import java.util.List;

import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import com.labcqrs.javaspringcqrs.query.domain.Product;
import com.labcqrs.javaspringcqrs.query.repository.ProductRepository;

import lombok.RequiredArgsConstructor;

/** Atende às consultas usando a projeção disponível no MongoDB. */
@Service
@RequiredArgsConstructor
public class ProductQueryService {
    private final ProductRepository productRepository;

    /** Lista os produtos ativos com suas avaliações. */
    public List<Product> getAllProducts() {
        return productRepository.findAll();
    }

    /** Retorna o produto ou responde com HTTP 404 quando a projeção não está visível. */
    public Product getProductById(Integer id) {
        return productRepository.findById(id)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Product not found"));
    }

    /** Seleciona os produtos que contêm o trecho informado no nome. */
    public List<Product> getProductsByName(String name) {
        return productRepository.findByNameContaining(name);
    }
}
