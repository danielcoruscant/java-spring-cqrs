package com.labcqrs.javaspringcqrs.command.application;

import com.labcqrs.javaspringcqrs.command.application.port.in.Command;
import com.labcqrs.javaspringcqrs.command.application.port.in.CommandBus;
import com.labcqrs.javaspringcqrs.command.application.port.out.EventOutbox;
import com.labcqrs.javaspringcqrs.command.application.port.out.ProductStore;
import com.labcqrs.javaspringcqrs.command.domain.Product;
import com.labcqrs.javaspringcqrs.command.domain.ProductEvent;
import com.labcqrs.javaspringcqrs.command.domain.Rating;

/** Coordena as regras de domínio, a persistência e o registro do evento na transação do comando. */
public record ProductCommandHandler(ProductStore products, EventOutbox outbox) implements CommandBus {

    /** Aplica o comando e envia à outbox o evento com os IDs definidos pela persistência. */
    @Override
    public void execute(Command command) {
        ProductEvent event = switch (command) {
            case Command.CreateProduct c -> {
                var product = Product.create(c.name(), c.description(), c.imageUrl(), c.value());
                yield new ProductEvent.Created(products.save(product));
            }
            case Command.UpdateProduct c -> {
                var updated = load(c.id()).update(c.name(), c.description(), c.imageUrl(), c.value());
                yield new ProductEvent.Updated(products.save(updated));
            }
            case Command.DeleteProduct c -> {
                var product = load(c.id());
                products.delete(product.id());
                yield new ProductEvent.Deleted(product.id());
            }
            case Command.CreateReview c -> {
                var review = load(c.productId()).review(c.userName(), new Rating(c.rating()));
                yield new ProductEvent.Reviewed(products.addReview(review));
            }
        };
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
