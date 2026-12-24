package com.labcqrs.javaspringcqrs.common.domain.event;

import lombok.Builder;

@Builder
public record ReviewEventPayload(Integer id, String userName, Integer rating, Integer productId) {
}
