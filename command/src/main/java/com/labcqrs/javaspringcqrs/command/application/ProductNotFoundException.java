package com.labcqrs.javaspringcqrs.command.application;

/** Indica que o produto exigido para alterar, avaliar ou excluir não foi encontrado. */
public class ProductNotFoundException extends RuntimeException {
    /** Inclui o identificador solicitado na mensagem de erro. */
    public ProductNotFoundException(int id) {
        super("Product " + id + " not found");
    }
}
