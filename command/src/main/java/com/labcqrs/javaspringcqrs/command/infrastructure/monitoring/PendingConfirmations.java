package com.labcqrs.javaspringcqrs.command.infrastructure.monitoring;

/** Quantidade e idade da pendência mais antiga, medidas no relógio do MySQL. */
record PendingConfirmations(long count, long oldestSeconds) {}
