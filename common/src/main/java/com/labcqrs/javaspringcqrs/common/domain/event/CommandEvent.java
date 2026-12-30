package com.labcqrs.javaspringcqrs.common.domain.event;

/**
 * Mensagem publicada no Kafka. O {@code eventId} vem da outbox e se mantém nas reentregas. Mensagens legadas
 * podem omiti-lo.
 *
 * @param <T> tipo dos dados associados ao evento
 */
public record CommandEvent<T>(Long eventId, EventType eventType, T payload) {
}
