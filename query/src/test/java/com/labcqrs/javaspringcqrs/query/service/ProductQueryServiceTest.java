package com.labcqrs.javaspringcqrs.query.service;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.ArgumentMatchers.any;

import java.math.BigDecimal;
import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.Test;

import com.labcqrs.javaspringcqrs.query.domain.Product;
import com.labcqrs.javaspringcqrs.query.domain.Review;
import com.labcqrs.javaspringcqrs.query.repository.ProductRepository;

class ProductQueryServiceTest {

    private final ProductRepository repository = mock(ProductRepository.class);
    private final ProductQueryService service = new ProductQueryService(repository);

    @Test
    void addsReviewWithoutLosingExistingReviews() {
        var existing = new Review("1", "First", 4);
        var review = new Review("7", "Second", 5);
        var product = new Product(42, "Product", "Description", BigDecimal.TEN, "image", List.of(existing));
        when(repository.findById(42)).thenReturn(Optional.of(product));

        service.addReview(42, review);

        verify(repository).save(product.toBuilder().reviews(List.of(existing, review)).build());
    }

    @Test
    void rejectsReviewWhenProductIsMissing() {
        when(repository.findById(42)).thenReturn(Optional.empty());

        assertThrows(RuntimeException.class, () -> service.addReview(42, new Review("7", "User", 5)));
        verify(repository, never()).save(any());
    }
}
