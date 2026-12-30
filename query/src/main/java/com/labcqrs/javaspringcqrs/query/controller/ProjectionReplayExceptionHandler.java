package com.labcqrs.javaspringcqrs.query.controller;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import com.labcqrs.javaspringcqrs.common.delivery.InvalidPayloadCorrectionException;

/** Trata as violações do contrato de correção na API interna da projeção. */
@RestControllerAdvice(assignableTypes = ProjectionReplayController.class)
class ProjectionReplayExceptionHandler {
    @ExceptionHandler(InvalidPayloadCorrectionException.class)
    @ResponseStatus(HttpStatus.BAD_REQUEST)
    void invalidCorrection() {}
}
