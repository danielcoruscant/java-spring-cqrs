package com.labcqrs.javaspringcqrs.command.application.port.out;

import com.labcqrs.javaspringcqrs.common.delivery.QuarantineSlice;

/** Origem dos dados de quarentena de uma etapa. */
@FunctionalInterface
public interface QuarantineSource {
    /** Retorna a faixa solicitada e o total filtrado. Limite zero solicita apenas a contagem. */
    QuarantineSlice fetch(Integer productId, int offset, int limit);
}
