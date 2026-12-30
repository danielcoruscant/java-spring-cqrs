package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.in.rest.request;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

/** Identifica o produto, o autor da avaliação e a nota informada. */
public record ReviewRequest(@NotNull Integer productId, @NotBlank String userName, @NotNull Integer rating) {}
