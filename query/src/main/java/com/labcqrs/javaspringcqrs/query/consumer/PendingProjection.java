package com.labcqrs.javaspringcqrs.query.consumer;

import java.time.Instant;

import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

import com.labcqrs.javaspringcqrs.common.delivery.QuarantinedEvent.PendingDlt;

/**
 * Registro da inbox identificado pela posição no Kafka. Mantém a mensagem original e o estado de processamento
 * até a conclusão.
 */
@Document("projection_inbox")
class PendingProjection {
    @Id String id;
    String productKey;
    long offset;
    String message;
    // As falhas de projeção e de envio ao tópico de erros (DLT) têm limites independentes.
    int attempts;
    int dltFailures;
    // Cada reprocessamento manual aceito inicia uma nova versão.
    long replayVersion;
    String lastError;
    // Durante a reserva, indica a expiração. Na quarentena, fica sem data para suspender tentativas.
    Instant nextAttemptAt;
    Instant deadLetteredAt;
    PendingDlt pendingDlt;
    String claim;
}
