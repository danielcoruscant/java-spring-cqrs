package com.labcqrs.javaspringcqrs.command.infrastructure.monitoring;

import java.time.Instant;

/** Somente dados operacionais, sem trace do Connect, credenciais ou payload de produto. */
record CdcRecoveryAlert(String connector, CdcRecoveryEvent event, int attempts, int maxAttempts,
        Instant nextCheckAt) {}
