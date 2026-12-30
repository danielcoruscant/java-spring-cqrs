package com.labcqrs.javaspringcqrs.command.application.port.in.command;

import java.math.BigDecimal;

/** Solicita um novo produto cujo ID será atribuído na persistência. */
public record CreateProduct(String name, String description, String imageUrl, BigDecimal value,
                            String idempotencyKey) implements Command {
    public CreateProduct(String name, String description, String imageUrl, BigDecimal value) {
        this(name, description, imageUrl, value, null);
    }
}
