package com.labcqrs.javaspringcqrs.common.delivery;

import java.util.List;

/** Fatia da quarentena de uma etapa, com o total de registros que atendem aos filtros antes da paginação. */
public record QuarantineSlice(List<QuarantinedEvent> content, long totalElements) {
    public static final int MAX_SIZE = 100;

    /** Preserva o resultado em uma lista imutável. */
    public QuarantineSlice {
        content = List.copyOf(content);
    }
}
