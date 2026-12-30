package com.labcqrs.javaspringcqrs.command.domain.event;

import com.labcqrs.javaspringcqrs.command.domain.Review;

/** Carrega a avaliação persistida e sua referência ao produto. */
public record ReviewCreated(Review review) implements ProductEvent {}
