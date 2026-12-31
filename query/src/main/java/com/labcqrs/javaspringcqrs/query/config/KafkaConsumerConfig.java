package com.labcqrs.javaspringcqrs.query.config;

import java.util.Map;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.listener.DefaultErrorHandler;

import com.labcqrs.javaspringcqrs.common.delivery.RetryPolicy;
import com.labcqrs.javaspringcqrs.query.consumer.retry.InboxBackOffExecution;

/** Configura as tentativas de entrega e a recuperação de falhas na gravação da inbox. */
@Configuration
class KafkaConsumerConfig {
    @Bean
    RetryPolicy retryPolicy(@Value("${delivery.retry.max-attempts}") int maxAttempts,
            @Value("${delivery.retry.initial-delay-ms}") long initial, @Value("${delivery.retry.max-delay-ms}") long max) {
        return new RetryPolicy(maxAttempts, initial, max);
    }

    /** Repete a entrega do Kafka com espera crescente enquanto a inbox não conseguir persistir a mensagem. */
    @Bean
    DefaultErrorHandler inboxErrorHandler(RetryPolicy retry) {
        var handler = new DefaultErrorHandler(() -> new InboxBackOffExecution(retry));
        handler.setClassifications(Map.of(), true);
        return handler;
    }
}
