package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.in.rest.handler;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import com.labcqrs.javaspringcqrs.command.application.exception.QuarantineOperationUnavailableException;
import com.labcqrs.javaspringcqrs.command.application.exception.InvalidQuarantineQueryException;
import com.labcqrs.javaspringcqrs.command.infrastructure.adapter.in.rest.QuarantineController;
import com.labcqrs.javaspringcqrs.common.delivery.InvalidPayloadCorrectionException;

import lombok.extern.slf4j.Slf4j;

/** Converte falhas dos casos de uso da quarentena em respostas HTTP sem expor dados internos. */
@RestControllerAdvice(assignableTypes = QuarantineController.class)
@Slf4j
public class QuarantineExceptionHandler {
    @ExceptionHandler({InvalidQuarantineQueryException.class, InvalidPayloadCorrectionException.class})
    @ResponseStatus(HttpStatus.BAD_REQUEST)
    void invalidRequest() {}

    @ExceptionHandler(QuarantineOperationUnavailableException.class)
    @ResponseStatus(HttpStatus.SERVICE_UNAVAILABLE)
    void unavailable(QuarantineOperationUnavailableException failure) {
        log.warn("{}: {}", failure.getClass().getSimpleName(), failure.getCause().getClass().getSimpleName());
    }
}
