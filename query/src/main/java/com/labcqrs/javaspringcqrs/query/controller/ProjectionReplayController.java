package com.labcqrs.javaspringcqrs.query.controller;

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

import com.labcqrs.javaspringcqrs.common.delivery.PayloadCorrection;
import com.labcqrs.javaspringcqrs.common.delivery.QuarantineSlice;
import com.labcqrs.javaspringcqrs.common.delivery.ReplayAccess;
import com.labcqrs.javaspringcqrs.common.delivery.ReplayRequest;
import com.labcqrs.javaspringcqrs.query.consumer.ProjectionQuarantine;
import com.labcqrs.javaspringcqrs.query.consumer.ProjectionReplay;

/** Expõe ao serviço de comandos a consulta e o reprocessamento da quarentena de projeções. */
@RestController
class ProjectionReplayController {
    private final ProjectionQuarantine quarantine;
    private final ProjectionReplay projections;
    private final String token;

    /** Configura os serviços da inbox e o token exigido nas chamadas internas. */
    ProjectionReplayController(ProjectionReplay projections, ProjectionQuarantine quarantine,
            @Value("${delivery.replay.token}") String token) {
        this.projections = projections;
        this.quarantine = quarantine;
        this.token = token;
    }

    /** Valida o acesso e a paginação. Aceita limite zero para consultar apenas o total. */
    @GetMapping("/internal/dlt")
    ResponseEntity<QuarantineSlice> list(
            @RequestHeader(value = HttpHeaders.AUTHORIZATION, required = false) String authorization,
            @RequestParam(required = false) Integer productId,
            @RequestParam int offset,
            @RequestParam int limit) {
        if (!ReplayAccess.authorized(token, authorization)) {
            return ResponseEntity.status(HttpStatus.UNAUTHORIZED).header(HttpHeaders.WWW_AUTHENTICATE, "Bearer").build();
        }
        if (offset < 0 || limit < 0 || limit > QuarantineSlice.MAX_SIZE || (productId != null && productId <= 0)) {
            return ResponseEntity.badRequest().build();
        }
        return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(quarantine.fetch(productId, offset, limit));
    }

    /** Confirma a correção somente após a atualização condicional da inbox. */
    @PutMapping("/internal/dlt/payload")
    ResponseEntity<Void> correctPayload(@RequestHeader(value = HttpHeaders.AUTHORIZATION, required = false)
            String authorization, @RequestBody PayloadCorrection request) {
        if (!ReplayAccess.authorized(token, authorization)) {
            return ResponseEntity.status(HttpStatus.UNAUTHORIZED).header(HttpHeaders.WWW_AUTHENTICATE, "Bearer").build();
        }
        if (!request.stage().equals("projection")) {
            return ResponseEntity.badRequest().build();
        }
        return projections.correctPayload(request) ? ResponseEntity.noContent().build()
                : ResponseEntity.status(HttpStatus.CONFLICT).build();
    }

    /** Aceita apenas a etapa de projeção. Retorna 202 ao reagendar a mensagem ou 204 se nada mudou. */
    @PostMapping("/internal/dlt/reprocess")
    ResponseEntity<Void> reprocess(@RequestHeader(value = HttpHeaders.AUTHORIZATION, required = false)
            String authorization, @RequestBody ReplayRequest request) {
        if (!ReplayAccess.authorized(token, authorization)) {
            return ResponseEntity.status(HttpStatus.UNAUTHORIZED).header(HttpHeaders.WWW_AUTHENTICATE, "Bearer").build();
        }
        if (!request.stage().equals("projection")) {
            return ResponseEntity.badRequest().build();
        }
        return projections.requeue(request) ? ResponseEntity.accepted().build() : ResponseEntity.noContent().build();
    }
}
