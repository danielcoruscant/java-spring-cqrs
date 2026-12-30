package com.labcqrs.javaspringcqrs.command.application.port.in.command;

/** Solicita a remoção do produto e de suas avaliações. */
public record DeleteProduct(int id) implements Command {}
