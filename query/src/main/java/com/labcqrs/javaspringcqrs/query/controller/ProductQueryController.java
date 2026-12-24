package com.labcqrs.javaspringcqrs.query.controller;

import java.util.ArrayList;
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

@RestController
@RequestMapping("/api/v1/products/query")
@AllArgsConstructor
public class ProductQueryController {

    final private ProductQueryService productQueryService;

    @GetMapping
    @ResponseStatus(HttpStatus.OK)
    public List<Product> getAllProducts(@RequestParam(required = false) final String name) {
        if (name != null) {
            List<Product> products = new ArrayList<>();
            productQueryService.getProductsByName(name).forEach(products::add);
            return products;
        }
        return productQueryService.getAllProducts();
    }

    @GetMapping("/{id}")
    @ResponseStatus(HttpStatus.OK)
    public Product getProductById(@PathVariable final Integer id) {
        return productQueryService.getProductById(id);
    }

}
