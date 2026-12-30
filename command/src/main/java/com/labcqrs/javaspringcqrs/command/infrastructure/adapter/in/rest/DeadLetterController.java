package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.in.rest;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.labcqrs.javaspringcqrs.command.application.QuarantineQuery;
import com.labcqrs.javaspringcqrs.command.application.ReplayHandler;
import com.labcqrs.javaspringcqrs.command.application.dto.QuarantinePage;
import com.labcqrs.javaspringcqrs.common.delivery.PayloadCorrection;
import com.labcqrs.javaspringcqrs.common.delivery.ReplayAccess;
import com.labcqrs.javaspringcqrs.common.delivery.ReplayRequest;

import lombok.extern.slf4j.Slf4j;

/** Expõe a consulta e o reprocessamento manual das quarentenas da outbox e da projeção. */
@RestController
@Slf4j
public class DeadLetterController {
    private final QuarantineQuery quarantine;
    private final ReplayHandler handler;
    private final String token;

    /** Configura os casos de uso e o token de acesso às operações administrativas. */
    public DeadLetterController(ReplayHandler handler, QuarantineQuery quarantine,
            @Value("${delivery.replay.token}") String token) {
        this.handler = handler;
        this.quarantine = quarantine;
        this.token = token;
    }

    /**
     * Lista falhas para usuários autorizados. Rejeita filtros inválidos e responde com HTTP 503 se uma fonte
     * falhar.
     */
    @GetMapping("/api/v1/dlt")
    public ResponseEntity<QuarantinePage> list(
            @RequestHeader(value = HttpHeaders.AUTHORIZATION, required = false) String authorization,
            @RequestParam(required = false) String stage,
            @RequestParam(required = false) Integer productId,
            @RequestParam(required = false) Integer productKey,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size) {
        if (!ReplayAccess.authorized(token, authorization)) {
            return ResponseEntity.status(HttpStatus.UNAUTHORIZED).header(HttpHeaders.WWW_AUTHENTICATE, "Bearer").build();
        }
        // Os parâmetros productId e productKey são alternativas para o mesmo filtro.
        if (productId != null && productKey != null && !productId.equals(productKey)) {
            return ResponseEntity.badRequest().build();
        }
        var result = quarantine.list(stage, productId != null ? productId : productKey, page, size);
        return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(result);
    }

    /** Corrige o registro retido e devolve a identidade atualizada para o reprocessamento manual. */
    @PutMapping("/api/v1/dlt/payload")
    public ResponseEntity<ReplayRequest> correctPayload(
            @RequestHeader(value = HttpHeaders.AUTHORIZATION, required = false) String authorization,
            @RequestBody PayloadCorrection request) {
        if (!ReplayAccess.authorized(token, authorization)) {
            return ResponseEntity.status(HttpStatus.UNAUTHORIZED).header(HttpHeaders.WWW_AUTHENTICATE, "Bearer").build();
        }
        if (!handler.correctPayload(request)) {
            return ResponseEntity.status(HttpStatus.CONFLICT).build();
        }
        var next = request.nextReplay();
        log.info("DLT payload corrected stage={} source={} product={} version={}",
                next.stage(), next.sourceId(), next.productKey(), next.replayVersion());
        return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(next);
    }

    /**
     * Responde com 202 quando o pedido foi aceito e 204 quando nada mudou. Uma falha na chamada à projeção
     * retorna 503.
     */
    @PostMapping("/api/v1/dlt/reprocess")
    public ResponseEntity<Void> reprocess(@RequestHeader(value = HttpHeaders.AUTHORIZATION, required = false)
            String authorization, @RequestBody ReplayRequest request) {
        if (!ReplayAccess.authorized(token, authorization)) {
            return ResponseEntity.status(HttpStatus.UNAUTHORIZED).header(HttpHeaders.WWW_AUTHENTICATE, "Bearer").build();
        }
        boolean accepted = handler.execute(request.stage(), request.sourceId(), request.productKey(),
                request.replayVersion());
        log.info("DLT replay stage={} source={} version={} accepted={}",
                request.stage(), request.sourceId(), request.replayVersion(), accepted);
        return accepted ? ResponseEntity.accepted().build() : ResponseEntity.noContent().build();
    }
}
