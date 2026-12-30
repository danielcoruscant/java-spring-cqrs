package com.labcqrs.javaspringcqrs.command.application.port.out;

import com.labcqrs.javaspringcqrs.command.domain.event.ProductEvent;

/** Porta para registrar eventos na mesma transação que altera o modelo de escrita. */
public interface EventOutbox {
    /** Guarda o evento para publicação posterior no Kafka. */
    void append(ProductEvent event);
}
