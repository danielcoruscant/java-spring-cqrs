package com.labcqrs.javaspringcqrs.command.infrastructure;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.transaction.support.TransactionTemplate;

import com.labcqrs.javaspringcqrs.command.application.ProductCommandHandler;
import com.labcqrs.javaspringcqrs.command.application.QuarantineQuery;
import com.labcqrs.javaspringcqrs.command.application.ReplayHandler;
import com.labcqrs.javaspringcqrs.command.application.port.in.CommandBus;
import com.labcqrs.javaspringcqrs.command.application.port.out.EventOutbox;
import com.labcqrs.javaspringcqrs.command.application.port.out.ProductCreationRequests;
import com.labcqrs.javaspringcqrs.command.application.port.out.ProductStore;
import com.labcqrs.javaspringcqrs.command.application.port.out.ReplayOutbox;
import com.labcqrs.javaspringcqrs.command.application.port.out.ReplayProjection;
import com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.http.ProjectionReplayClient;
import com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox.OutboxAdministrationAdapter;
import com.labcqrs.javaspringcqrs.common.delivery.RetryPolicy;

/** Conecta os casos de uso de escrita, consulta de falhas e reprocessamento aos adaptadores de infraestrutura. */
@Configuration
class CommandConfiguration {
    /** Configura os limites de publicação e envio à DLT e os intervalos entre tentativas. */
    @Bean
    RetryPolicy retryPolicy(@Value("${delivery.retry.max-attempts}") int maxAttempts,
            @Value("${delivery.retry.max-dlt-attempts}") int maxDltAttempts,
            @Value("${delivery.retry.initial-delay-ms}") long initial, @Value("${delivery.retry.max-delay-ms}") long max) {
        return new RetryPolicy(maxAttempts, initial, max, maxDltAttempts);
    }

    /** Combina a consulta local da outbox com a consulta remota da inbox. */
    @Bean
    QuarantineQuery quarantineQuery(OutboxAdministrationAdapter outbox, ProjectionReplayClient projections) {
        return new QuarantineQuery(outbox, projections);
    }

    /** Associa cada etapa de reprocessamento ao serviço responsável. */
    @Bean
    ReplayHandler replayHandler(ReplayOutbox outbox, ReplayProjection projections) {
        return new ReplayHandler(outbox, projections);
    }

    /** Reserva a chave, grava o produto e inclui o evento na outbox na mesma transação. */
    @Bean
    CommandBus commandBus(ProductStore products, EventOutbox outbox, ProductCreationRequests requests,
            TransactionTemplate transactions) {
        var handler = new ProductCommandHandler(products, outbox, requests);
        return command -> transactions.executeWithoutResult(status -> handler.execute(command));
    }
}
