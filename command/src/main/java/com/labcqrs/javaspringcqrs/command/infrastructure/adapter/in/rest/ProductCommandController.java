package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.in.rest;

import java.math.BigDecimal;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import com.labcqrs.javaspringcqrs.command.application.ProductNotFoundException;
import com.labcqrs.javaspringcqrs.command.application.port.in.Command;
import com.labcqrs.javaspringcqrs.command.application.port.in.CommandBus;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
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

    /** Dados de criação e atualização. O domínio exige a imagem na criação. */
    record ProductRequest(@NotBlank String name, @NotBlank String description, String imageUrl,
                          @NotNull BigDecimal value) {}

    /** Identifica o produto, o autor da avaliação e a nota informada. */
    record ReviewRequest(@NotNull Integer productId, @NotBlank String userName, @NotNull Integer rating) {}

    /** Solicita a criação do produto e responde com HTTP 201 em caso de sucesso. */
    @PostMapping("/products")
    @ResponseStatus(HttpStatus.CREATED)
    public void createProduct(@RequestBody @Valid ProductRequest body) {
        commands.execute(new Command.CreateProduct(body.name(), body.description(), body.imageUrl(), body.value()));
    }

    /** Atualiza os dados do produto identificado na URL. */
    @PutMapping("/products/{id}")
    public void updateProduct(@PathVariable int id, @RequestBody @Valid ProductRequest body) {
        commands.execute(new Command.UpdateProduct(id, body.name(), body.description(), body.imageUrl(), body.value()));
    }

    /** Solicita a exclusão do produto e responde com HTTP 204 em caso de sucesso. */
    @DeleteMapping("/products/{id}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void deleteProduct(@PathVariable int id) {
        commands.execute(new Command.DeleteProduct(id));
    }

    /** Registra uma avaliação para um produto existente. */
    @PostMapping("/reviews")
    @ResponseStatus(HttpStatus.CREATED)
    public void createReview(@RequestBody @Valid ReviewRequest body) {
        commands.execute(new Command.CreateReview(body.productId(), body.userName(), body.rating()));
    }

    /** Responde com HTTP 404 quando o comando exige um produto inexistente. */
    @ExceptionHandler(ProductNotFoundException.class)
    @ResponseStatus(HttpStatus.NOT_FOUND)
    void productNotFound() {}

    /** Responde com HTTP 400 quando os dados violam uma regra do domínio. */
    @ExceptionHandler(IllegalArgumentException.class)
    @ResponseStatus(HttpStatus.BAD_REQUEST)
    void invalidCommand() {}
}
