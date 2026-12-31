package com.labcqrs.javaspringcqrs.command.application.exception;

/** Não foi possível confirmar o reagendamento dos eventos em quarentena. */
public final class ReplayUnavailableException extends QuarantineOperationUnavailableException {
    public ReplayUnavailableException(Throwable cause) {
        super("Cannot confirm quarantine replay", cause);
    }
}
