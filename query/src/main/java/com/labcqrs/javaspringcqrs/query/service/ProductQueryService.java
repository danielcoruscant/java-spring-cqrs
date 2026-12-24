package com.labcqrs.javaspringcqrs.query.service;

import java.util.ArrayList;
import java.util.List;

import org.springframework.stereotype.Service;

import com.labcqrs.javaspringcqrs.query.domain.Product;
import com.labcqrs.javaspringcqrs.query.domain.Review;
import com.labcqrs.javaspringcqrs.query.repository.ProductRepository;

import lombok.AllArgsConstructor;

@Service
@AllArgsConstructor
public class ProductQueryService {

    private ProductRepository productRepository;

    public List<Product> getAllProducts() {
        return productRepository.findAll();
    }

    public Product getProductById(Integer id) {
        return productRepository.findById(id).orElseThrow(() -> new RuntimeException("Product not found"));
    }

    public Iterable<Product> getProductsByName(String name) {
        return productRepository.findByNameContaining(name);
    }

    public void save(Product product) {
        productRepository.save(product);
    }

    public void update(Product product) {
        var productSaved = productRepository.findById(product.id())
                .orElseThrow(() -> new RuntimeException("Product not found"));
        var productToUpdate = productSaved.toBuilder()
                .name(product.name())
                .description(product.description())
                .value(product.value())
                .imageUrl(product.imageUrl())
                .build();
        productRepository.save(productToUpdate);
    }

    public void deleteById(Integer id) {
        productRepository.deleteById(id);
    }

    public void addReview(Integer productId, Review review) {
        Product product = productRepository.findById(productId)
                .orElseThrow(() -> new RuntimeException("Product not found"));
        var reviews = new ArrayList<>(product.reviews());
        reviews.add(review);
        var updatedProduct = product.toBuilder()
                .reviews(reviews)
                .build();
        productRepository.save(updatedProduct);
    }

}
