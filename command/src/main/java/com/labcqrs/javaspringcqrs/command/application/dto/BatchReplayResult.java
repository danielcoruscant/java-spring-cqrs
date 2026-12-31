package com.labcqrs.javaspringcqrs.command.application.dto;

/** Reagendamentos confirmados nesta chamada, sem antecipar o resultado dos workers. */
public record BatchReplayResult(int selected, int requeued, int skipped) {}
