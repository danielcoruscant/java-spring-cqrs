package com.labcqrs.javaspringcqrs.query;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/** Ponto de entrada do serviço de leitura e projeção de produtos. */
@SpringBootApplication
public class QueryApplication {

    /** Inicia o contexto Spring que recebe eventos e atende às consultas. */
    public static void main(String[] args) {
        SpringApplication.run(QueryApplication.class, args);
    }
}
