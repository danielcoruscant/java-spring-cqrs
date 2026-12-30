package com.labcqrs.javaspringcqrs.command.application.port.out;

/** Porta de reprocessamento de eventos retidos no banco de escrita. */
public interface ReplayOutbox {
    /** Informa se o evento foi liberado para publicação no ciclo de quarentena indicado. */
    boolean requeue(long sourceId, int productId, long version);
}
