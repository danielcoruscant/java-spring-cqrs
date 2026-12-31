package com.labcqrs.javaspringcqrs.command.infrastructure.monitoring;

/** Transições que exigem ação depois do commit da reserva. */
enum CdcRecoveryEvent {
    DETECTED, RESTART, EXHAUSTED, RECOVERED
}
