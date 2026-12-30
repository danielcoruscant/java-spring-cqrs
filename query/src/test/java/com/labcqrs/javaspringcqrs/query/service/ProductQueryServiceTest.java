package com.labcqrs.javaspringcqrs.query.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

import com.labcqrs.javaspringcqrs.query.domain.Product;
import com.labcqrs.javaspringcqrs.query.repository.ProductRepository;

class ProductQueryServiceTest {
    private final ProductRepository repository = mock(ProductRepository.class);
    private final ProductQueryService service = new ProductQueryService(repository);

    @Test
    void readsProductsAndFiltersByName() {
        var product = new Product(42, "Product", "Description", BigDecimal.TEN, "image", List.of());
        when(repository.findAll()).thenReturn(List.of(product));
        when(repository.findByNameContaining("prod")).thenReturn(List.of(product));
        when(repository.findById(42)).thenReturn(Optional.of(product));

        assertEquals(List.of(product), service.getAllProducts());
        assertEquals(List.of(product), service.getProductsByName("prod"));
        assertEquals(product, service.getProductById(42));
    }

    @Test
    void reportsMissingProduct() {
        var error = assertThrows(ResponseStatusException.class, () -> service.getProductById(42));
        assertEquals(HttpStatus.NOT_FOUND, error.getStatusCode());
    }
}
