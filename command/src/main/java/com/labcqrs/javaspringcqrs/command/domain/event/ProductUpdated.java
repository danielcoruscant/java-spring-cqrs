package com.labcqrs.javaspringcqrs.command.domain.event;

import com.labcqrs.javaspringcqrs.command.domain.Product;

/** Carrega os dados do produto após a alteração. */
public record ProductUpdated(Product product) implements ProductEvent {}
