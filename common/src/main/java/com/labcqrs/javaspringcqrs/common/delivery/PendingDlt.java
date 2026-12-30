package com.labcqrs.javaspringcqrs.common.delivery;

import java.time.Instant;

/** Registra quando o envio à DLT foi suspenso, quantas falhas ocorreram e o erro disponível. */
public record PendingDlt(Instant since, int failures, String error) {}
