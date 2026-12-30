package com.labcqrs.javaspringcqrs.command.application;

/** A mesma chave de criação já foi utilizada com dados diferentes. */
public class IdempotencyConflictException extends RuntimeException {}
