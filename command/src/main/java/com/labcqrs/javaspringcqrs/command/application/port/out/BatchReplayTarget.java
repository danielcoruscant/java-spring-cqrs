package com.labcqrs.javaspringcqrs.command.application.port.out;

import java.util.List;

import com.labcqrs.javaspringcqrs.common.delivery.ReplayRequest;

/** Percorre a quarentena por identificador estável mesmo com liberações simultâneas. */
public interface BatchReplayTarget {
    List<ReplayRequest> candidates(Integer productId, String before);

    /** Libera apenas as versões ainda retidas, preservando a posição de cada evento. */
    int requeueBatch(List<ReplayRequest> selection);
}
