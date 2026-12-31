package com.labcqrs.javaspringcqrs.query.controller;

import java.util.List;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.labcqrs.javaspringcqrs.common.delivery.PayloadCorrection;
import com.labcqrs.javaspringcqrs.common.delivery.QuarantineSlice;
import com.labcqrs.javaspringcqrs.common.delivery.ReplayRequest;
import com.labcqrs.javaspringcqrs.query.consumer.ProjectionQuarantine;
import com.labcqrs.javaspringcqrs.query.consumer.ProjectionReplay;

/** Expõe ao serviço de comandos a consulta e o reprocessamento da quarentena de projeções. */
@RestController
class ProjectionReplayController {
    private final ProjectionQuarantine quarantine;
    private final ProjectionReplay projections;

    /** Configura os serviços da inbox. */
    ProjectionReplayController(ProjectionReplay projections, ProjectionQuarantine quarantine) {
        this.projections = projections;
        this.quarantine = quarantine;
    }

    /** Valida o acesso e a paginação. Aceita limite zero para consultar apenas o total. */
    @GetMapping("/internal/quarantine")
    ResponseEntity<QuarantineSlice> list(
            @RequestParam(required = false) Integer productId,
            @RequestParam int offset,
            @RequestParam int limit) {
        if (offset < 0 || limit < 0 || limit > QuarantineSlice.MAX_SIZE || (productId != null && productId <= 0)) {
            return ResponseEntity.badRequest().build();
        }
        return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(quarantine.fetch(productId, offset, limit));
    }

    /** Confirma a correção somente após a atualização condicional da inbox. */
    @PutMapping("/internal/quarantine/payload")
    ResponseEntity<Void> correctPayload(@RequestBody PayloadCorrection request) {
        if (!request.stage().equals("projection")) {
            return ResponseEntity.badRequest().build();
        }
        return projections.correctPayload(request) ? ResponseEntity.noContent().build()
                : ResponseEntity.status(HttpStatus.CONFLICT).build();
    }

    /** Aceita apenas a etapa de projeção. Retorna 202 ao reagendar a mensagem ou 204 se nada mudou. */
    @PostMapping("/internal/quarantine/reprocess")
    ResponseEntity<Void> reprocess(@RequestBody ReplayRequest request) {
        if (!request.stage().equals("projection")) {
            return ResponseEntity.badRequest().build();
        }
        return projections.requeue(request) ? ResponseEntity.accepted().build() : ResponseEntity.noContent().build();
    }

    @GetMapping("/internal/quarantine/reprocess/candidates")
    ResponseEntity<List<ReplayRequest>> candidates(
            @RequestParam(required = false) Integer productId, @RequestParam(required = false) String before) {
        if ((productId != null && productId <= 0) || (before != null && !before.matches("tp-query:[0-9]{1,10}:[0-9]{1,19}"))) {
            return ResponseEntity.badRequest().build();
        }
        return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(quarantine.candidates(productId, before));
    }

    @PostMapping("/internal/quarantine/reprocess/batch")
    ResponseEntity<Integer> reprocessBatch(@RequestBody List<ReplayRequest> selection) {
        if (selection.isEmpty() || selection.size() > QuarantineSlice.MAX_SIZE
                || selection.stream().anyMatch(item -> item == null || !"projection".equals(item.stage()))) {
            return ResponseEntity.badRequest().build();
        }
        return ResponseEntity.ok(projections.requeueBatch(selection));
    }
}
