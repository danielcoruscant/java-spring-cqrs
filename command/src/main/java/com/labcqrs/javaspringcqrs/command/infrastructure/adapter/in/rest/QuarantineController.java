package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.in.rest;

import org.springframework.http.CacheControl;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.labcqrs.javaspringcqrs.command.application.BatchReplayHandler;
import com.labcqrs.javaspringcqrs.command.application.QuarantineQuery;
import com.labcqrs.javaspringcqrs.command.application.ReplayHandler;
import com.labcqrs.javaspringcqrs.command.application.dto.BatchReplayResult;
import com.labcqrs.javaspringcqrs.command.application.dto.QuarantinePage;
import com.labcqrs.javaspringcqrs.command.infrastructure.adapter.in.rest.request.BatchReplayRequest;
import com.labcqrs.javaspringcqrs.common.delivery.PayloadCorrection;
import com.labcqrs.javaspringcqrs.common.delivery.ReplayRequest;

import lombok.extern.slf4j.Slf4j;

/** Expõe a consulta e o reprocessamento manual das quarentenas da outbox e da projeção. */
@RestController
@Slf4j
public class QuarantineController {
    private final QuarantineQuery quarantine;
    private final ReplayHandler handler;
    private final BatchReplayHandler batches;

    /** Configura os casos de uso das operações de quarentena. */
    public QuarantineController(ReplayHandler handler, QuarantineQuery quarantine, BatchReplayHandler batches) {
        this.handler = handler;
        this.quarantine = quarantine;
        this.batches = batches;
    }

    /**
     * Lista falhas para usuários autorizados. Rejeita filtros inválidos e responde com HTTP 503 se uma fonte
     * falhar.
     */
    @GetMapping("/api/v1/quarantine")
    public ResponseEntity<QuarantinePage> list(
            @RequestParam(required = false) String stage,
            @RequestParam(required = false) Integer productId,
            @RequestParam(required = false) Integer productKey,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size) {
        // Os parâmetros productId e productKey são alternativas para o mesmo filtro.
        if (productId != null && productKey != null && !productId.equals(productKey)) {
            return ResponseEntity.badRequest().build();
        }
        var result = quarantine.list(stage, productId != null ? productId : productKey, page, size);
        return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(result);
    }

    /** Corrige o registro retido e devolve a identidade atualizada para o reprocessamento manual. */
    @PutMapping("/api/v1/quarantine/payload")
    public ResponseEntity<ReplayRequest> correctPayload(@RequestBody PayloadCorrection request) {
        if (!handler.correctPayload(request)) {
            return ResponseEntity.status(HttpStatus.CONFLICT).build();
        }
        var next = request.nextReplay();
        log.info("Quarantine payload corrected stage={} source={} product={} version={}",
                next.stage(), next.sourceId(), next.productKey(), next.replayVersion());
        return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(next);
    }

    /**
     * Responde com 202 quando o pedido foi aceito e 204 quando nada mudou. Uma falha na chamada à projeção
     * retorna 503.
     */
    @PostMapping("/api/v1/quarantine/reprocess")
    public ResponseEntity<Void> reprocess(@RequestBody ReplayRequest request) {
        boolean accepted = handler.execute(request.stage(), request.sourceId(), request.productKey(),
                request.replayVersion());
        log.info("Quarantine replay stage={} source={} version={} accepted={}",
                request.stage(), request.sourceId(), request.replayVersion(), accepted);
        return accepted ? ResponseEntity.accepted().build() : ResponseEntity.noContent().build();
    }

    @PostMapping("/api/v1/quarantine/reprocess/batch")
    public ResponseEntity<BatchReplayResult> reprocessBatch(@RequestBody BatchReplayRequest request) {
        var result = batches.execute(request.productId(), request.stage());
        log.info("Quarantine batch stage={} product={} result={}", request.stage(), request.productId(), result);
        return ResponseEntity.status(result.requeued() == 0 ? HttpStatus.OK : HttpStatus.ACCEPTED)
                .cacheControl(CacheControl.noStore()).body(result);
    }
}
