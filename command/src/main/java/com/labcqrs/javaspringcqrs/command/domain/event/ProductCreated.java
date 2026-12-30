package com.labcqrs.javaspringcqrs.command.domain.event;

import com.labcqrs.javaspringcqrs.command.domain.Product;

/** Fornece os dados iniciais do produto com o ID gerado. */
public record ProductCreated(Product product) implements ProductEvent {}
