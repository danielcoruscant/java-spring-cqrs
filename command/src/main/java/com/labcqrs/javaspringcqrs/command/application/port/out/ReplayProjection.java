package com.labcqrs.javaspringcqrs.command.application.port.out;

/** Porta de reprocessamento das mensagens retidas no serviço de leitura. */
public interface ReplayProjection {
    /** Informa se a mensagem identificada pela posição Kafka, chave e versão foi liberada na inbox. */
    boolean requeue(String sourceId, String productKey, long version);
}
