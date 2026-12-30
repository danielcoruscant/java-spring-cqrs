package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.in.rest.request;

import java.math.BigDecimal;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

/** Dados de criação e atualização. O domínio exige a imagem na criação. */
public record ProductRequest(@NotBlank String name, @NotBlank String description, String imageUrl,
                             @NotNull BigDecimal value) {}
