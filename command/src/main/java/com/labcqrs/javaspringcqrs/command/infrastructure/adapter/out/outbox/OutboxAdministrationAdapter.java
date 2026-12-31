package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox;

import java.util.List;
import java.util.function.Function;
import java.util.function.Supplier;

import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.transaction.TransactionTimedOutException;

import com.labcqrs.javaspringcqrs.command.application.exception.PayloadCorrectionException;
import com.labcqrs.javaspringcqrs.command.application.exception.QuarantineOperationUnavailableException;
import com.labcqrs.javaspringcqrs.command.application.exception.QuarantineUnavailableException;
import com.labcqrs.javaspringcqrs.command.application.exception.ReplayUnavailableException;
import com.labcqrs.javaspringcqrs.command.application.port.out.QuarantineSource;
import com.labcqrs.javaspringcqrs.command.application.port.out.ReplayOutbox;
import com.labcqrs.javaspringcqrs.common.delivery.PayloadCorrection;
import com.labcqrs.javaspringcqrs.common.delivery.QuarantineSlice;
import com.labcqrs.javaspringcqrs.common.delivery.ReplayRequest;

import lombok.RequiredArgsConstructor;

/** Traduz falhas fora dos serviços transacionais para incluir erros na abertura e no commit. */
@Component
@RequiredArgsConstructor
public class OutboxAdministrationAdapter implements QuarantineSource, ReplayOutbox {
    private final OutboxQuarantine quarantine;
    private final OutboxReplay replay;

    @Override
    public QuarantineSlice fetch(Integer productId, int offset, int limit) {
        return execute(() -> quarantine.fetch(productId, offset, limit), QuarantineUnavailableException::new);
    }

    @Override
    public boolean correctPayload(PayloadCorrection request) {
        return execute(() -> replay.correctPayload(request), PayloadCorrectionException::new);
    }

    @Override
    public boolean requeue(long sourceId, int productId, long version) {
        // O reprocessamento local mantém o tratamento padrão para falhas de persistência.
        return replay.requeue(sourceId, productId, version);
    }

    /** Violações de integridade e erros de SQL seguem o tratamento padrão do servidor. */
    private <T> T execute(Supplier<T> operation, Function<RuntimeException, QuarantineOperationUnavailableException> unavailable) {
        try {
            return operation.get();
        } catch (TransientDataAccessException | RecoverableDataAccessException | DataAccessResourceFailureException
                | CannotCreateTransactionException | TransactionTimedOutException | TransactionSystemException ex) {
            throw unavailable.apply(ex);
        }
    }

    @Override
    public List<ReplayRequest> candidates(Integer productId, String before) {
        return execute(() -> replay.candidates(productId, before), QuarantineUnavailableException::new);
    }

    @Override
    public int requeueBatch(List<ReplayRequest> selection) {
        return execute(() -> replay.requeueBatch(selection), ReplayUnavailableException::new);
    }
}
