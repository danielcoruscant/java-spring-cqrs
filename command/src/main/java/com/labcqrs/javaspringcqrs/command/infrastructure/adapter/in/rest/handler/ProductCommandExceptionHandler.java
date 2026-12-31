package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.in.rest.handler;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import com.labcqrs.javaspringcqrs.command.application.IdempotencyConflictException;
import com.labcqrs.javaspringcqrs.command.application.ProductNotFoundException;
import com.labcqrs.javaspringcqrs.command.application.exception.PublicationPendingException;
import com.labcqrs.javaspringcqrs.command.infrastructure.adapter.in.rest.ProductCommandController;

/** Traduz as exceções dos comandos de produtos e avaliações em respostas HTTP sem corpo. */
@RestControllerAdvice(assignableTypes = ProductCommandController.class)
public class ProductCommandExceptionHandler {
    @ExceptionHandler(PublicationPendingException.class)
    @ResponseStatus(HttpStatus.SERVICE_UNAVAILABLE)
    void publicationPending() {}

    @ExceptionHandler(IdempotencyConflictException.class)
    @ResponseStatus(HttpStatus.CONFLICT)
    void conflictingKey() {}

    @ExceptionHandler(ProductNotFoundException.class)
    @ResponseStatus(HttpStatus.NOT_FOUND)
    void productNotFound() {}

    @ExceptionHandler(IllegalArgumentException.class)
    @ResponseStatus(HttpStatus.BAD_REQUEST)
    void invalidCommand() {}
}
