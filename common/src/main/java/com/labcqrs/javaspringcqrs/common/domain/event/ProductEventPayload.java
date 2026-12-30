package com.labcqrs.javaspringcqrs.common.domain.event;

import java.math.BigDecimal;

/** Dados enviados na criação e na atualização do produto. As avaliações chegam em eventos próprios. */
public record ProductEventPayload(Integer id, String name, String description, BigDecimal value, String imageUrl) {
}
