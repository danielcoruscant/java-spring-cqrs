package com.labcqrs.javaspringcqrs.command.handler;

import com.labcqrs.javaspringcqrs.command.domain.dto.CommandDTO;

public interface CommandHandler<C extends CommandDTO> {

    void handle(C command);

}
