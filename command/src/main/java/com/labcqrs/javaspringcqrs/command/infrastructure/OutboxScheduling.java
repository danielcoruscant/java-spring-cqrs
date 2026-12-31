package com.labcqrs.javaspringcqrs.command.infrastructure;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Agenda a publicação por polling ou a limpeza, o monitoramento e a recuperação em CDC.
 * A propriedade {@code outbox.scheduling.enabled} desativa todos esses agendamentos.
 */
@Configuration
@EnableScheduling
@ConditionalOnProperty(name = "outbox.scheduling.enabled", matchIfMissing = true)
class OutboxScheduling {}
