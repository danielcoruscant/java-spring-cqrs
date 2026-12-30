package com.labcqrs.javaspringcqrs.command.application.exception;

/** O filtro ou a paginação da consulta de quarentena é inválido. */
public final class InvalidQuarantineQueryException extends IllegalArgumentException {
    public InvalidQuarantineQueryException() {
        super("Invalid quarantine filters or pagination");
    }
}
