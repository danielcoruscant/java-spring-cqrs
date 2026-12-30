package com.labcqrs.javaspringcqrs.command.application.port.in.command;

import java.math.BigDecimal;

/** Substitui os dados do produto identificado pelo ID. */
public record UpdateProduct(int id, String name, String description, String imageUrl, BigDecimal value)
        implements Command {}
