package com.labcqrs.javaspringcqrs.command.application.exception;

/** Uma das fontes necessárias para listar a quarentena está indisponível. */
public final class QuarantineUnavailableException extends QuarantineOperationUnavailableException {
    public QuarantineUnavailableException(Throwable cause) {
        super("Cannot load quarantine", cause);
    }
}
