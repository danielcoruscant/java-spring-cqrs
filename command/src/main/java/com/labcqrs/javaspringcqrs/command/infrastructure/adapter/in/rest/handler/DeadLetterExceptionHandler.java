package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.in.rest.handler;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import com.labcqrs.javaspringcqrs.command.application.exception.DltUnavailableException;
import com.labcqrs.javaspringcqrs.command.application.exception.InvalidQuarantineQueryException;
import com.labcqrs.javaspringcqrs.command.infrastructure.adapter.in.rest.DeadLetterController;
import com.labcqrs.javaspringcqrs.common.delivery.InvalidPayloadCorrectionException;

import lombok.extern.slf4j.Slf4j;

/** Converte falhas dos casos de uso da DLT em respostas HTTP sem expor dados internos. */
@RestControllerAdvice(assignableTypes = DeadLetterController.class)
@Slf4j
public class DeadLetterExceptionHandler {
    @ExceptionHandler({InvalidQuarantineQueryException.class, InvalidPayloadCorrectionException.class})
    @ResponseStatus(HttpStatus.BAD_REQUEST)
    void invalidRequest() {}

    @ExceptionHandler(DltUnavailableException.class)
    @ResponseStatus(HttpStatus.SERVICE_UNAVAILABLE)
    void unavailable(DltUnavailableException failure) {
        log.warn("{}: {}", failure.getClass().getSimpleName(), failure.getCause().getClass().getSimpleName());
    }
}
