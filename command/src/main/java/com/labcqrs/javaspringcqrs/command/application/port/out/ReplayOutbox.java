package com.labcqrs.javaspringcqrs.command.application.port.out;

import com.labcqrs.javaspringcqrs.common.delivery.PayloadCorrection;

/** Porta de reprocessamento de eventos retidos no banco de escrita. */
public interface ReplayOutbox extends BatchReplayTarget {
    /** Informa se o evento foi liberado para publicação no ciclo de quarentena indicado. */
    boolean requeue(long sourceId, int productId, long version);

    /** Corrige o conteúdo e avança a versão mantendo a retenção até o reprocessamento explícito. */
    boolean correctPayload(PayloadCorrection request);
}
