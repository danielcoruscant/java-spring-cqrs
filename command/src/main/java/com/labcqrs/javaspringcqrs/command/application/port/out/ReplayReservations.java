package com.labcqrs.javaspringcqrs.command.application.port.out;

/** Abre uma execução independente por requisição de reprocessamento em lote. */
public interface ReplayReservations {
    ReplayLease open();
}
