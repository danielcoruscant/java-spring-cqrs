package com.labcqrs.javaspringcqrs.command.application;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.labcqrs.javaspringcqrs.command.application.port.in.command.CreateProduct;
import com.labcqrs.javaspringcqrs.command.application.port.in.command.CreateReview;
import com.labcqrs.javaspringcqrs.command.application.port.in.command.DeleteProduct;
import com.labcqrs.javaspringcqrs.command.application.port.in.command.UpdateProduct;
import com.labcqrs.javaspringcqrs.command.application.port.out.EventOutbox;
import com.labcqrs.javaspringcqrs.command.application.port.out.ProductCreationRequests;
import com.labcqrs.javaspringcqrs.command.application.port.out.ProductStore;
import com.labcqrs.javaspringcqrs.command.domain.Product;
import com.labcqrs.javaspringcqrs.command.domain.Rating;
import com.labcqrs.javaspringcqrs.command.domain.Review;
import com.labcqrs.javaspringcqrs.command.domain.event.ReviewCreated;

class ProductCommandHandlerTest {
    private final ProductStore store = mock(ProductStore.class);
    private final EventOutbox outbox = mock(EventOutbox.class);
    private final ProductCreationRequests requests = mock(ProductCreationRequests.class);
    private final ProductCommandHandler handler = new ProductCommandHandler(store, outbox, requests);
    private final Product product = new Product(1, "Product", "Description", "image", BigDecimal.TEN);

    @Test
    void repeatedCreationSkipsBothWrites() {
        var draft = Product.create("Name", "Description", "image", BigDecimal.ONE);
        when(requests.reserve("key", draft)).thenReturn(false);
        handler.execute(new CreateProduct("Name", "Description", "image", BigDecimal.ONE, "key"));
        verify(requests).reserve("key", draft);
        verifyNoInteractions(store, outbox);
    }

    @Test
    void invalidCommandsDoNotGenerateEvents() {
        assertThrows(ProductNotFoundException.class, () -> handler.execute(new DeleteProduct(42)));
        assertThrows(IllegalArgumentException.class, () -> handler.execute(
                new CreateProduct("Name", "Description", "", BigDecimal.ONE)));
        when(store.findForUpdate(1)).thenReturn(Optional.of(product));
        assertThrows(IllegalArgumentException.class, () -> handler.execute(
                new UpdateProduct(1, "", "Description", null, BigDecimal.ONE)));
        assertThrows(IllegalArgumentException.class, () -> handler.execute(new CreateReview(1, " ", 4)));
        verifyNoInteractions(outbox);
    }

    @Test
    void validatesProductEvenWhenCalledOutsideRest() {
        assertThrows(IllegalArgumentException.class, () -> Product.create(null, "Description", "image", BigDecimal.ONE));
        assertThrows(IllegalArgumentException.class, () -> Product.create("Name", null, "image", BigDecimal.ONE));
        assertThrows(IllegalArgumentException.class, () -> Product.create("Name", " ", "image", BigDecimal.ONE));
        assertThrows(IllegalArgumentException.class, () -> Product.create("Name", "Description", null, BigDecimal.ONE));
        assertThrows(IllegalArgumentException.class, () -> Product.create("Name", "Description", "image", null));
    }

    @Test
    void requiresPersistedProductAndValidReview() {
        var draft = Product.create("Name", "Description", "image", BigDecimal.ONE);
        assertThrows(IllegalArgumentException.class, () -> draft.review("User", new Rating(4)));
        assertThrows(IllegalArgumentException.class, () -> product.review(null, new Rating(4)));
        assertThrows(IllegalArgumentException.class, () -> product.review("User", null));
        assertThrows(IllegalArgumentException.class, () -> new Rating(-1));
    }

    @ParameterizedTest
    @ValueSource(ints = { 0, 5 })
    void emitsReviewWithGeneratedId(int score) {
        var saved = new Review(9, 1, "User", new Rating(score));
        when(store.findForUpdate(1)).thenReturn(Optional.of(product));
        when(store.addReview(product.review("User", new Rating(score)))).thenReturn(saved);

        handler.execute(new CreateReview(1, "User", score));

        verify(outbox).append(new ReviewCreated(saved));
    }
}
