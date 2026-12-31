package com.labcqrs.javaspringcqrs.command.application.port.out;

import java.util.List;

import com.labcqrs.javaspringcqrs.common.delivery.ReplayRequest;

/** Mantém as reservas de uma execução até o fim do reagendamento ou a perda da posse. */
public interface ReplayLease extends AutoCloseable {
    List<ReplayRequest> reserve(List<ReplayRequest> candidates);

    void checkOwnership();

    @Override
    void close();
}
