package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.in.rest;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import com.labcqrs.javaspringcqrs.command.application.IdempotencyConflictException;
import com.labcqrs.javaspringcqrs.command.application.ProductNotFoundException;
import com.labcqrs.javaspringcqrs.command.application.port.in.CommandBus;
import com.labcqrs.javaspringcqrs.command.application.port.in.command.CreateProduct;
import com.labcqrs.javaspringcqrs.command.application.port.in.command.CreateReview;
import com.labcqrs.javaspringcqrs.command.application.port.in.command.DeleteProduct;
import com.labcqrs.javaspringcqrs.command.application.port.in.command.UpdateProduct;
import com.labcqrs.javaspringcqrs.command.infrastructure.adapter.in.rest.request.ProductRequest;
import com.labcqrs.javaspringcqrs.command.infrastructure.adapter.in.rest.request.ReviewRequest;

import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;

/**
 * Recebe comandos de produtos e avaliações. A resposta confirma a escrita, enquanto a projeção é atualizada de
 * forma assíncrona.
 */
@RestController
@RequestMapping("/api/v1")
@RequiredArgsConstructor
public class ProductCommandController {
    private final CommandBus commands;

    /** Exige uma chave de idempotência e responde com HTTP 201 na criação e nas repetições equivalentes. */
    @PostMapping("/products")
    @ResponseStatus(HttpStatus.CREATED)
    public void createProduct(@RequestBody @Valid ProductRequest body,
            @RequestHeader("Idempotency-Key") String key) {
        if (!key.matches("[A-Za-z0-9._:-]{1,128}")) {
            throw new IllegalArgumentException("Invalid Idempotency-Key");
        }
        commands.execute(new CreateProduct(body.name(), body.description(), body.imageUrl(), body.value(), key));
    }

    /** Atualiza os dados do produto identificado na URL. */
    @PutMapping("/products/{id}")
    public void updateProduct(@PathVariable int id, @RequestBody @Valid ProductRequest body) {
        commands.execute(new UpdateProduct(id, body.name(), body.description(), body.imageUrl(), body.value()));
    }

    /** Solicita a exclusão do produto e responde com HTTP 204 em caso de sucesso. */
    @DeleteMapping("/products/{id}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void deleteProduct(@PathVariable int id) {
        commands.execute(new DeleteProduct(id));
    }

    /** Registra uma avaliação para um produto existente. */
    @PostMapping("/reviews")
    @ResponseStatus(HttpStatus.CREATED)
    public void createReview(@RequestBody @Valid ReviewRequest body) {
        commands.execute(new CreateReview(body.productId(), body.userName(), body.rating()));
    }

    /** A chave já confirmou a criação de um produto com outros dados. */
    @ExceptionHandler(IdempotencyConflictException.class)
    @ResponseStatus(HttpStatus.CONFLICT)
    void conflictingKey() {}

    /** Responde com HTTP 404 quando o comando exige um produto inexistente. */
    @ExceptionHandler(ProductNotFoundException.class)
    @ResponseStatus(HttpStatus.NOT_FOUND)
    void productNotFound() {}

    /** Responde com HTTP 400 quando os dados violam uma regra do domínio. */
    @ExceptionHandler(IllegalArgumentException.class)
    @ResponseStatus(HttpStatus.BAD_REQUEST)
    void invalidCommand() {}
}
