package com.labcqrs.javaspringcqrs.command.domain.event;

/** Alterações de domínio que a outbox converte em mensagens para a projeção. */
public sealed interface ProductEvent permits ProductCreated, ProductUpdated, ProductDeleted, ReviewCreated {}
