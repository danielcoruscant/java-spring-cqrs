package com.labcqrs.javaspringcqrs.command;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/** Ponto de entrada do serviço de escrita de produtos e avaliações. */
@SpringBootApplication
public class CommandApplication {

    /** Inicia o contexto Spring com a API de comandos e a integração com a outbox. */
    public static void main(String[] args) {
        SpringApplication.run(CommandApplication.class, args);
    }
}
