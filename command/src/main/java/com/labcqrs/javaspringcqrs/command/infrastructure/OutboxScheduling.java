package com.labcqrs.javaspringcqrs.command.infrastructure;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Ativa o agendamento da publicação da outbox por padrão. A propriedade {@code outbox.scheduling.enabled}
 * permite desativá-lo.
 */
@Configuration
@EnableScheduling
@ConditionalOnProperty(name = "outbox.scheduling.enabled", matchIfMissing = true)
class OutboxScheduling {}
