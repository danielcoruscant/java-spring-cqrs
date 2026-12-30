package com.labcqrs.javaspringcqrs.common.domain.event;

/**
 * Dados de uma avaliação. O {@code id} identifica a avaliação e o {@code productId} determina a projeção de
 * destino.
 */
public record ReviewEventPayload(Integer id, String userName, Integer rating, Integer productId) {
}
