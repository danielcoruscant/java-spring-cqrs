package com.labcqrs.javaspringcqrs.command.application.dto;

import java.util.List;

import com.labcqrs.javaspringcqrs.common.delivery.QuarantinedEvent;

/** Página da consulta com os totais de eventos e páginas das etapas selecionadas. */
public record QuarantinePage(List<QuarantinedEvent> content, int page, int size,
                             long totalElements, long totalPages) {}
