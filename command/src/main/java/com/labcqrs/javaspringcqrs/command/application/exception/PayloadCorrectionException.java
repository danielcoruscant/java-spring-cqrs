package com.labcqrs.javaspringcqrs.command.application.exception;

/** Não foi possível confirmar a gravação da correção do payload. */
public final class PayloadCorrectionException extends DltUnavailableException {
    public PayloadCorrectionException(Throwable cause) {
        super("Cannot confirm payload correction", cause);
    }
}
