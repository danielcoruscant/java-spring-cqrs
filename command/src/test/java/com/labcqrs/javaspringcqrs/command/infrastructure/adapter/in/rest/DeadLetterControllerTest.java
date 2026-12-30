package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.in.rest;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.transaction.CannotCreateTransactionException;

import com.labcqrs.javaspringcqrs.command.application.QuarantineQuery;
import com.labcqrs.javaspringcqrs.command.application.ReplayHandler;
import com.labcqrs.javaspringcqrs.command.application.exception.PayloadCorrectionException;
import com.labcqrs.javaspringcqrs.command.application.exception.QuarantineUnavailableException;
import com.labcqrs.javaspringcqrs.command.application.exception.ReplayUnavailableException;
import com.labcqrs.javaspringcqrs.command.application.port.out.QuarantineSource;
import com.labcqrs.javaspringcqrs.command.application.port.out.ReplayOutbox;
import com.labcqrs.javaspringcqrs.command.application.port.out.ReplayProjection;
import com.labcqrs.javaspringcqrs.command.infrastructure.adapter.in.rest.handler.DeadLetterExceptionHandler;
import com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.http.ProjectionReplayClient;
import com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox.OutboxAdministrationAdapter;
import com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox.OutboxQuarantine;
import com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox.OutboxReplay;
import com.labcqrs.javaspringcqrs.common.delivery.InvalidPayloadCorrectionException;
import com.labcqrs.javaspringcqrs.common.delivery.QuarantineSlice;
import com.labcqrs.javaspringcqrs.common.delivery.QuarantinedEvent;
import com.labcqrs.javaspringcqrs.common.delivery.ReplayRequest;
import com.sun.net.httpserver.HttpServer;

import jakarta.servlet.ServletException;
import tools.jackson.databind.json.JsonMapper;

class DeadLetterControllerTest {
    private MockMvc mvc(ReplayHandler handler, QuarantineQuery query) {
        return MockMvcBuilders.standaloneSetup(new DeadLetterController(handler, query, "test"))
                .setControllerAdvice(new DeadLetterExceptionHandler()).build();
    }

    @Test
    void hidesLocalStorageFailuresWhenListingAndCorrectingQuarantinedEvents() throws Exception {
        var quarantine = mock(OutboxQuarantine.class);
        var replay = mock(OutboxReplay.class);
        var outbox = new OutboxAdministrationAdapter(quarantine, replay);
        var mvc = mvc(new ReplayHandler(outbox, mock(ReplayProjection.class)), new QuarantineQuery(outbox, mock(QuarantineSource.class)));
        var databaseFailure = new DataAccessResourceFailureException("private database details");
        var transactionFailure = new CannotCreateTransactionException("private transaction details");
        when(quarantine.fetch(null, 0, 20)).thenThrow(databaseFailure);
        when(replay.correctPayload(any())).thenThrow(databaseFailure).thenThrow(transactionFailure);

        mvc.perform(get("/api/v1/dlt").header("Authorization", "Bearer test").param("stage", "outbox"))
                .andExpect(status().isServiceUnavailable()).andExpect(content().string(""))
                .andExpect(result -> assertSame(databaseFailure,
                        assertInstanceOf(QuarantineUnavailableException.class, result.getResolvedException()).getCause()));
        var edit = put("/api/v1/dlt/payload").header("Authorization", "Bearer test")
                .contentType(MediaType.APPLICATION_JSON).content("""
                        {"stage":"outbox","sourceId":"2","productKey":"42","replayVersion":0,"payload":42}
                        """);
        for (var cause : List.of(databaseFailure, transactionFailure)) {
            mvc.perform(edit).andExpect(status().isServiceUnavailable()).andExpect(content().string(""))
                    .andExpect(result -> assertSame(cause,
                            assertInstanceOf(PayloadCorrectionException.class, result.getResolvedException()).getCause()));
        }
    }

    @Test
    void localReplayFailuresKeepTheDefaultServerErrorHandling() {
        var local = mock(OutboxReplay.class);
        var outbox = new OutboxAdministrationAdapter(mock(OutboxQuarantine.class), local);
        var mvc = mvc(new ReplayHandler(outbox, mock(ReplayProjection.class)), mock(QuarantineQuery.class));
        var failure = new DataAccessResourceFailureException("local replay unavailable");
        when(local.requeue(2L, 42, 0L)).thenThrow(failure);
        var replay = post("/api/v1/dlt/reprocess").header("Authorization", "Bearer test")
                .contentType(MediaType.APPLICATION_JSON).content("""
                        {"stage":"outbox","sourceId":"2","productKey":"42","replayVersion":0}
                        """);
        var error = assertThrows(ServletException.class, () -> mvc.perform(replay));
        assertSame(failure, error.getCause());
    }

    @Test
    void combinesLocalAndRemoteQuarantinesAndRejectsPartialResults() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var received = new AtomicReference<String>();
        var auth = new AtomicReference<String>();
        var code = new AtomicInteger(200);
        server.createContext("/internal/dlt", exchange -> {
            try (exchange) {
                auth.set(exchange.getRequestHeaders().getFirst("Authorization"));
                received.set(exchange.getRequestURI().getQuery());
                var bytes = """
                        {"content":[{"stage":"projection","sourceId":"tp-query:0:7","productKey":"42",
                        "replayVersion":2,"deadLetteredAt":"2026-10-10T10:00:00Z","attempts":5,"error":"error"}],
                        "totalElements":1}
                        """.getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(code.get(), bytes.length);
                exchange.getResponseBody().write(bytes);
            }
        });
        server.start();
        try {
            var target = new ProjectionReplayClient("http://127.0.0.1:" + server.getAddress().getPort(), "test");
            var local = new QuarantinedEvent("outbox", "8", "42", 1L, Instant.EPOCH, 5, "error");
            var query = new QuarantineQuery((productId, offset, limit) -> new QuarantineSlice(List.of(local), 1),
                    target);
            var mvc = mvc(mock(ReplayHandler.class), query);
            var request = get("/api/v1/dlt").param("productId", "42").param("size", "2")
                    .header("Authorization", "Bearer test");
            mvc.perform(request).andExpect(status().isOk())
                    .andExpect(jsonPath("$.content[0].stage").value("outbox"))
                    .andExpect(jsonPath("$.content[1].stage").value("projection"))
                    .andExpect(jsonPath("$.content[1].replayVersion").value(2))
                    .andExpect(jsonPath("$.totalElements").value(2))
                    .andExpect(jsonPath("$.totalPages").value(1));
            assertEquals("Bearer test", auth.get());
            assertEquals("offset=0&limit=1&productId=42", received.get());
            code.set(503);
            mvc.perform(request).andExpect(status().isServiceUnavailable())
                    .andExpect(result -> assertInstanceOf(QuarantineUnavailableException.class,
                            result.getResolvedException()));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void forwardsCorrectionAndReturnsNewReplayIdentityOnlyAfterConfirmation() throws Exception {
        var mapper = JsonMapper.builder().build();
        var received = new AtomicReference<String>();
        var auth = new AtomicReference<String>();
        var code = new AtomicInteger(204);
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/internal/dlt/payload", exchange -> {
            try (exchange) {
                auth.set(exchange.getRequestHeaders().getFirst("Authorization"));
                received.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
                exchange.sendResponseHeaders(exchange.getRequestMethod().equals("PUT") ? code.get() : 405, -1);
            }
        });
        server.start();
        try {
            var target = new ProjectionReplayClient("http://127.0.0.1:" + server.getAddress().getPort(), "test");
            var outbox = mock(ReplayOutbox.class);
            var mvc = mvc(new ReplayHandler(outbox, target), mock(QuarantineQuery.class));
            var body = """
                    {"stage":"projection","sourceId":"tp-query:0:6","productKey":"42","replayVersion":4,
                     "payload":{"id":7,"productId":42,"userName":"Ana","rating":5}}
                    """;
            var edit = put("/api/v1/dlt/payload").header("Authorization", "Bearer test")
                    .contentType(MediaType.APPLICATION_JSON).content(body);
            mvc.perform(edit).andExpect(status().isOk())
                    .andExpect(jsonPath("$.replayVersion").value(5))
                    .andExpect(jsonPath("$.sourceId").value("tp-query:0:6"))
                    .andExpect(jsonPath("$.payload").doesNotExist());
            assertEquals("Bearer test", auth.get());
            assertEquals(mapper.readTree(body), mapper.readTree(received.get()));
            code.set(409);
            mvc.perform(edit).andExpect(status().isConflict());
            code.set(400);
            mvc.perform(edit).andExpect(status().isBadRequest())
                    .andExpect(result -> assertInstanceOf(InvalidPayloadCorrectionException.class,
                            result.getResolvedException()));
            code.set(500);
            mvc.perform(edit).andExpect(status().isServiceUnavailable())
                    .andExpect(result -> assertInstanceOf(PayloadCorrectionException.class,
                            result.getResolvedException()));
            code.set(200);
            mvc.perform(edit).andExpect(status().isServiceUnavailable());
            verifyNoInteractions(outbox);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void forwardsOnlyReplayIdentityAndHandlesUnavailableQuery() throws Exception {
        var mapper = JsonMapper.builder().build();
        var received = new AtomicReference<ReplayRequest>();
        var auth = new AtomicReference<String>();
        var code = new AtomicInteger(202);
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/internal/dlt/reprocess", exchange -> {
            try (exchange) {
                auth.set(exchange.getRequestHeaders().getFirst("Authorization"));
                received.set(mapper.readValue(exchange.getRequestBody(), ReplayRequest.class));
                exchange.sendResponseHeaders(code.get(), -1);
            }
        });
        server.start();
        try {
            var target = new ProjectionReplayClient("http://127.0.0.1:" + server.getAddress().getPort(), "test");
            var outbox = mock(ReplayOutbox.class);
            var mvc = mvc(new ReplayHandler(outbox, target), mock(QuarantineQuery.class));
            var request = new ReplayRequest("projection", "tp-query:0:111", "42", 3L);
            var replay = post("/api/v1/dlt/reprocess").header("Authorization", "Bearer test")
                    .contentType(MediaType.APPLICATION_JSON).content(mapper.writeValueAsString(request));
            mvc.perform(replay).andExpect(status().isAccepted());
            assertEquals(request, received.get());
            assertEquals("Bearer test", auth.get());
            code.set(204);
            mvc.perform(replay).andExpect(status().isNoContent());
            code.set(500);
            mvc.perform(replay).andExpect(status().isServiceUnavailable())
                    .andExpect(result -> assertInstanceOf(ReplayUnavailableException.class,
                            result.getResolvedException()));
            code.set(200);
            mvc.perform(replay).andExpect(status().isServiceUnavailable());
            verifyNoInteractions(outbox);
        } finally {
            server.stop(0);
        }
    }
}
