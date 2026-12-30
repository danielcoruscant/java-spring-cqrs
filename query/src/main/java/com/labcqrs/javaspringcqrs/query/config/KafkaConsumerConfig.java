package com.labcqrs.javaspringcqrs.query.config;

import java.util.Map;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;

import com.labcqrs.javaspringcqrs.common.delivery.RetryPolicy;

/** Configura as tentativas de entrega e a recuperação de falhas na gravação da inbox. */
@Configuration
class KafkaConsumerConfig {
    /** Monta a política com limites separados para a projeção e o envio à DLT. */
    @Bean
    RetryPolicy retryPolicy(@Value("${delivery.retry.max-attempts}") int maxAttempts,
            @Value("${delivery.retry.max-dlt-attempts}") int maxDltAttempts,
            @Value("${delivery.retry.initial-delay-ms}") long initial, @Value("${delivery.retry.max-delay-ms}") long max) {
        return new RetryPolicy(maxAttempts, initial, max, maxDltAttempts);
    }

    /** Repete a entrega do Kafka com espera crescente enquanto a inbox não conseguir persistir a mensagem. */
    @Bean
    DefaultErrorHandler inboxErrorHandler(RetryPolicy retry) {
        var backoff = new ExponentialBackOff(retry.initialDelayMs(), 2);
        backoff.setMaxInterval(retry.maxDelayMs());
        var handler = new DefaultErrorHandler(backoff);
        handler.setClassifications(Map.of(), true);
        return handler;
    }
}
