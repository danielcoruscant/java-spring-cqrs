package com.labcqrs.javaspringcqrs.command.application;

import java.util.ArrayList;
import java.util.List;

import com.labcqrs.javaspringcqrs.common.delivery.QuarantineSlice;
import com.labcqrs.javaspringcqrs.common.delivery.QuarantinedEvent;

/** Combina os eventos retidos na outbox e na projeção em uma consulta paginada. */
public record QuarantineQuery(Source outbox, Source projection) {
    /** Origem dos dados de quarentena de uma etapa. */
    @FunctionalInterface
    public interface Source {
        /** Retorna a faixa solicitada e o total filtrado. Limite zero solicita apenas a contagem. */
        QuarantineSlice fetch(Integer productId, int offset, int limit);
    }

    /** Página da consulta com os totais de eventos e páginas das etapas selecionadas. */
    public record Page(List<QuarantinedEvent> content, int page, int size, long totalElements, long totalPages) {}

    /** Valida os filtros e a paginação e consulta a etapa solicitada ou ambas, começando pela outbox. */
    public Page list(String stage, Integer productId, int page, int size) {
        if (page < 0 || size < 1 || size > QuarantineSlice.MAX_SIZE || page > Integer.MAX_VALUE / size
                || (productId != null && productId <= 0)
                || (stage != null && !"outbox".equals(stage) && !"projection".equals(stage))) {
            throw new IllegalArgumentException("Invalid quarantine filters or pagination");
        }

        // O deslocamento considera uma lista única com todos os registros da outbox antes dos da projeção.
        int offset = page * size;
        var rows = new ArrayList<QuarantinedEvent>(size);
        long total = 0;
        if (!"projection".equals(stage)) {
            var first = outbox.fetch(productId, offset, size);
            rows.addAll(first.content());
            total = first.totalElements();
        }
        if (!"outbox".equals(stage)) {
            // Desconta os registros da outbox e pede à projeção apenas os itens que faltam na página.
            int skip = (int) Math.max(0L, offset - total);
            var second = projection.fetch(productId, skip, size - rows.size());
            rows.addAll(second.content());
            total += second.totalElements();
        }
        return new Page(List.copyOf(rows), page, size, total, Math.ceilDiv(total, size));
    }
}
