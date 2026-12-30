package com.labcqrs.javaspringcqrs.common.domain.event;

/** Indica ao consumidor como interpretar o conteúdo e qual operação aplicar à projeção. */
public enum EventType {

    PRODUCT_CREATED,
    PRODUCT_UPDATED,
    PRODUCT_DELETED,
    REVIEW_CREATED

}
