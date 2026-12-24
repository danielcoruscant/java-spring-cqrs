package com.labcqrs.javaspringcqrs.common.domain.event;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;

@Getter
@AllArgsConstructor
@NoArgsConstructor
public class CommandEvent<T> {

    private EventType eventType;

    private T payload;

}
