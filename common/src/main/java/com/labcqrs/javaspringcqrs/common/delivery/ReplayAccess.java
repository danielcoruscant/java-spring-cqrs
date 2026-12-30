package com.labcqrs.javaspringcqrs.common.delivery;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

/** Centraliza a verificação de acesso aos endpoints de quarentena e reprocessamento. */
public final class ReplayAccess {
    /** Impede a instanciação desta classe de métodos estáticos. */
    private ReplayAccess() {}

    /** Exige um token configurado e o cabeçalho Bearer correspondente. Um token em branco desabilita o acesso. */
    public static boolean authorized(String token, String authorization) {
        return !token.isBlank() && authorization != null && MessageDigest.isEqual(
                ("Bearer " + token).getBytes(StandardCharsets.UTF_8),
                authorization.getBytes(StandardCharsets.UTF_8));
    }
}
