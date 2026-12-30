package com.labcqrs.javaspringcqrs.command.application.port.in.command;

/** Operações aceitas pelo serviço de escrita antes da geração dos eventos de domínio. */
public sealed interface Command permits CreateProduct, UpdateProduct, DeleteProduct, CreateReview {}
