package com.labcqrs.javaspringcqrs.command.application;

import com.labcqrs.javaspringcqrs.command.application.port.in.CommandBus;
import com.labcqrs.javaspringcqrs.command.application.port.in.command.Command;
import com.labcqrs.javaspringcqrs.command.application.port.in.command.CreateProduct;
import com.labcqrs.javaspringcqrs.command.application.port.in.command.CreateReview;
import com.labcqrs.javaspringcqrs.command.application.port.in.command.DeleteProduct;
import com.labcqrs.javaspringcqrs.command.application.port.in.command.UpdateProduct;
import com.labcqrs.javaspringcqrs.command.application.port.out.EventOutbox;
import com.labcqrs.javaspringcqrs.command.application.port.out.ProductCreationRequests;
import com.labcqrs.javaspringcqrs.command.application.port.out.ProductStore;
import com.labcqrs.javaspringcqrs.command.domain.Product;
import com.labcqrs.javaspringcqrs.command.domain.Rating;
import com.labcqrs.javaspringcqrs.command.domain.event.ProductCreated;
import com.labcqrs.javaspringcqrs.command.domain.event.ProductDeleted;
import com.labcqrs.javaspringcqrs.command.domain.event.ProductEvent;
import com.labcqrs.javaspringcqrs.command.domain.event.ProductUpdated;
import com.labcqrs.javaspringcqrs.command.domain.event.ReviewCreated;

/** Coordena as regras de domínio, a persistência e o registro do evento na transação do comando. */
public record ProductCommandHandler(ProductStore products, EventOutbox outbox,
                                    ProductCreationRequests requests) implements CommandBus {

    /** Aplica o comando e envia à outbox o evento com os IDs definidos pela persistência. */
    @Override
    public void execute(Command command) {
        ProductEvent event;
        switch (command) {
            case CreateProduct c -> {
                var product = Product.create(c.name(), c.description(), c.imageUrl(), c.value());
                if (c.idempotencyKey() != null && !requests.reserve(c.idempotencyKey(), product)) {
                    return;
                }
                event = new ProductCreated(products.save(product));
            }
            case UpdateProduct c -> {
                var updated = load(c.id()).update(c.name(), c.description(), c.imageUrl(), c.value());
                event = new ProductUpdated(products.save(updated));
            }
            case DeleteProduct c -> {
                var product = load(c.id());
                products.delete(product.id());
                event = new ProductDeleted(product.id());
            }
            case CreateReview c -> {
                var review = load(c.productId()).review(c.userName(), new Rating(c.rating()));
                event = new ReviewCreated(products.addReview(review));
            }
        }
        outbox.append(event);
    }

    /**
     * Busca o produto com bloqueio de escrita. Se ele estiver ausente, interrompe o comando antes de gerar o
     * evento.
     */
    private Product load(int id) {
        return products.findForUpdate(id).orElseThrow(() -> new ProductNotFoundException(id));
    }
}
