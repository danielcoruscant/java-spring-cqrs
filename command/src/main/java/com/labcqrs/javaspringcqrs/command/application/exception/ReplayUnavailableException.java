package com.labcqrs.javaspringcqrs.command.application.exception;

/** Não foi possível confirmar o reagendamento do evento na projeção. */
public final class ReplayUnavailableException extends DltUnavailableException {
    public ReplayUnavailableException(Throwable cause) {
        super("Cannot confirm projection replay", cause);
    }
}
