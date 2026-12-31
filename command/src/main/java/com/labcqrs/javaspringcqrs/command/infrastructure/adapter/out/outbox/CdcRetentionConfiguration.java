package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox;

import java.util.Map;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

import tools.jackson.databind.ObjectMapper;

/** O consumidor de confirmações e a limpeza existem somente na estratégia CDC. */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "outbox.publisher.strategy", havingValue = "cdc")
class CdcRetentionConfiguration {
    @Bean
    CdcConfirmationListener cdcConfirmationListener(JdbcClient db, ObjectMapper mapper) {
        return new CdcConfirmationListener(db, mapper);
    }

    @Bean
    CdcRetention cdcRetention(JdbcClient db, @Value("${outbox.cdc.retention-seconds}") long retentionSeconds,
            @Value("${outbox.cdc.batch-size}") int batchSize) {
        return new CdcRetention(db, retentionSeconds, batchSize);
    }

    /** Uma indisponibilidade do banco, inclusive no commit, não pode descartar uma confirmação. */
    @Bean
    DefaultErrorHandler confirmationErrorHandler() {
        var handler = new DefaultErrorHandler(new FixedBackOff(2000, FixedBackOff.UNLIMITED_ATTEMPTS));
        handler.setClassifications(Map.of(), true);
        return handler;
    }
}
