package com.labcqrs.javaspringcqrs.command.application.port.out;

import com.labcqrs.javaspringcqrs.common.delivery.PayloadCorrection;

/** Porta de reprocessamento das mensagens retidas no serviço de leitura. */
public interface ReplayProjection extends BatchReplayTarget {
    /** Informa se a mensagem identificada pela posição Kafka, chave e versão foi liberada na inbox. */
    boolean requeue(String sourceId, String productKey, long version);

    /** Corrige o conteúdo e avança a versão mantendo a retenção até o reprocessamento explícito. */
    boolean correctPayload(PayloadCorrection request);
}
