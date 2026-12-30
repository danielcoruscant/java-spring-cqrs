package com.labcqrs.javaspringcqrs.command.application.port.in;

import com.labcqrs.javaspringcqrs.command.application.port.in.command.Command;

/** Porta de entrada para alterações de produtos e avaliações. */
public interface CommandBus {
    /** Executa o comando e registra o evento correspondente na outbox. */
    void execute(Command command);
}
