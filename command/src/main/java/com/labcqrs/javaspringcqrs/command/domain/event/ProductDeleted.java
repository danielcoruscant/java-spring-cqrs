package com.labcqrs.javaspringcqrs.command.domain.event;

/** Preserva o ID necessário para marcar a exclusão na projeção. */
public record ProductDeleted(int productId) implements ProductEvent {}
