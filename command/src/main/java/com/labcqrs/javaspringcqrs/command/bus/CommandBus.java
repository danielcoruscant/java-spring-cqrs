package com.labcqrs.javaspringcqrs.command.bus;

import org.springframework.context.ApplicationContext;
import org.springframework.stereotype.Component;

import com.labcqrs.javaspringcqrs.command.domain.dto.CommandDTO;
import com.labcqrs.javaspringcqrs.command.handler.CommandHandler;

import ch.qos.logback.core.util.StringUtil;
import lombok.AllArgsConstructor;

@Component
@AllArgsConstructor
public class CommandBus {

    private final ApplicationContext applicationContext;

    public void execute(CommandDTO command) {
        try {
            @SuppressWarnings("unchecked")
            final var handler = (CommandHandler<CommandDTO>) applicationContext.getBean(
                    StringUtil.lowercaseFirstLetter(command.getClass().getSimpleName() + "Handler"));
            handler.handle(command);
        } catch (Exception e) {
            throw new RuntimeException("Command handler execution failed", e);
        }
    }

}
