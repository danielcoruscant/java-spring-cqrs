package com.labcqrs.javaspringcqrs.command.application.exception;

import java.util.Objects;

/** Falha de uma dependência que impede confirmar uma operação administrativa da DLT. */
public abstract sealed class DltUnavailableException extends RuntimeException
        permits QuarantineUnavailableException, PayloadCorrectionException, ReplayUnavailableException {
    protected DltUnavailableException(String message, Throwable cause) {
        super(message, Objects.requireNonNull(cause));
    }
}
