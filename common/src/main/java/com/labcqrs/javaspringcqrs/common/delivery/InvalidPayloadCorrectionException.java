package com.labcqrs.javaspringcqrs.common.delivery;

/** O conteúdo proposto para a correção viola o contrato do evento retido. */
public final class InvalidPayloadCorrectionException extends IllegalArgumentException {
    public InvalidPayloadCorrectionException(String message) {
        super(message);
    }

    public InvalidPayloadCorrectionException(String message, Throwable cause) {
        super(message, cause);
    }
}
