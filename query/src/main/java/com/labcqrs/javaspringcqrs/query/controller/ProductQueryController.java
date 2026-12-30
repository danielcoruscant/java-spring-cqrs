package com.labcqrs.javaspringcqrs.query.controller;

import java.util.List;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import com.labcqrs.javaspringcqrs.query.domain.Product;
import com.labcqrs.javaspringcqrs.query.service.ProductQueryService;

import lombok.AllArgsConstructor;

/** Disponibiliza a projeção de produtos pela API de leitura. */
@RestController
@RequestMapping("/api/v1/products/query")
@AllArgsConstructor
public class ProductQueryController {

    private final ProductQueryService productQueryService;

    /** Lista os produtos ativos e aplica a busca por nome quando o parâmetro é informado. */
    @GetMapping
    @ResponseStatus(HttpStatus.OK)
    public List<Product> getAllProducts(@RequestParam(required = false) final String name) {
        if (name != null) {
            return productQueryService.getProductsByName(name);
        }
        return productQueryService.getAllProducts();
    }

    /** Consulta um produto pelo ID, incluindo as avaliações já projetadas. */
    @GetMapping("/{id}")
    @ResponseStatus(HttpStatus.OK)
    public Product getProductById(@PathVariable final Integer id) {
        return productQueryService.getProductById(id);
    }

}
