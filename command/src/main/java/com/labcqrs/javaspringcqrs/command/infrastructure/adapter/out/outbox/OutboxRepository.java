package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox;

import java.time.Instant;
import java.util.Optional;

import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.Repository;
import org.springframework.data.repository.query.Param;

import jakarta.persistence.LockModeType;

/** Seleciona e bloqueia eventos da outbox mantendo a ordem de publicação por produto. */
interface OutboxRepository extends Repository<OutboxEntry, Long> {
    /**
     * Reserva o evento elegível mais antigo. Um evento anterior pendente bloqueia apenas os sucessores do
     * mesmo produto.
     */
    @Query(value = """
            SELECT current_event.*
            FROM outbox_events current_event
            -- Ignora eventos em quarentena e aguarda o horário da próxima tentativa.
            WHERE current_event.dead_lettered_at IS NULL
              AND (current_event.next_attempt_at IS NULL OR current_event.next_attempt_at <= :now)
              -- Uma falha definitiva da DLT exige reprocessamento manual.
              AND NOT EXISTS (
                  SELECT 1 FROM pending_dlt_events pending
                  WHERE pending.event_id = current_event.id
              )
              -- Um evento anterior do mesmo produto bloqueia seus sucessores
              -- mesmo se aguarda nova tentativa, reprocessamento manual ou está em quarentena.
              AND NOT EXISTS (
                  SELECT 1
                  FROM outbox_events previous_event
                  WHERE previous_event.product_id = current_event.product_id
                    AND previous_event.id < current_event.id
              )
            -- Seleciona o evento elegível mais antigo, um por transação.
            ORDER BY current_event.id
            LIMIT 1
            -- Pula registros bloqueados por outros publicadores.
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    Optional<OutboxEntry> findReady(@Param("now") Instant now);

    /** Bloqueia o primeiro evento do produto para coordenar o reprocessamento com o publicador. */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    Optional<OutboxEntry> findFirstByProductIdOrderByIdAsc(int productId);

    /** Remove o registro após a confirmação da publicação no tópico de destino. */
    void delete(OutboxEntry entry);
}
