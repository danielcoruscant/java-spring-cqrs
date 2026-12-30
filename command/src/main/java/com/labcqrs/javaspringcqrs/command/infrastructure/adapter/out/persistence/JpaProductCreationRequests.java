package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.persistence;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.UUID;

import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import com.labcqrs.javaspringcqrs.command.application.IdempotencyConflictException;
import com.labcqrs.javaspringcqrs.command.application.port.out.ProductCreationRequests;
import com.labcqrs.javaspringcqrs.command.domain.Product;

import jakarta.persistence.EntityManager;
import jakarta.persistence.LockModeType;
import lombok.RequiredArgsConstructor;

/** Serializa somente requisições com a mesma chave, inclusive entre instâncias do serviço. */
@Repository
@RequiredArgsConstructor
class JpaProductCreationRequests implements ProductCreationRequests {
    private final EntityManager entities;

    @Override
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean reserve(String key, Product draft) {
        String keyHash = digest(key);
        String requestHash = digest(draft.name(), draft.description(), draft.imageUrl(),
                draft.value().stripTrailingZeros().toString());
        String owner = UUID.randomUUID().toString();

        // A chave primária faz a segunda transação aguardar o commit ou rollback da primeira.
        // O identificador preservado no conflito evita depender da contagem de linhas do driver.
        entities.createNativeQuery("""
                INSERT INTO product_creation_requests (key_hash, request_hash, owner_id)
                VALUES (:keyHash, :requestHash, :owner)
                ON DUPLICATE KEY UPDATE key_hash = key_hash
                """)
                .setParameter("keyHash", keyHash)
                .setParameter("requestHash", requestHash)
                .setParameter("owner", owner)
                .executeUpdate();
        var stored = entities.find(ProductCreationRequest.class, keyHash, LockModeType.PESSIMISTIC_WRITE);
        if (!requestHash.equals(stored.requestHash)) {
            throw new IdempotencyConflictException();
        }
        return owner.equals(stored.ownerId);
    }

    /** Prefixa cada campo com o seu tamanho para manter os limites entre valores. */
    private static String digest(String... fields) {
        try {
            var hash = MessageDigest.getInstance("SHA-256");
            for (String field : fields) {
                byte[] bytes = field.getBytes(StandardCharsets.UTF_8);
                hash.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
                hash.update(bytes);
            }
            return HexFormat.of().formatHex(hash.digest());
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException(ex);
        }
    }
}
