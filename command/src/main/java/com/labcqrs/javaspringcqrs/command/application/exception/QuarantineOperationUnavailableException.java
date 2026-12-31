package com.labcqrs.javaspringcqrs.command.application.exception;

import java.util.Objects;

/** Falha de uma dependência que impede confirmar uma operação administrativa da quarentena. */
public abstract sealed class QuarantineOperationUnavailableException extends RuntimeException
        permits QuarantineUnavailableException, PayloadCorrectionException, ReplayUnavailableException {
    protected QuarantineOperationUnavailableException(String message, Throwable cause) {
        super(message, Objects.requireNonNull(cause));
    }
}
