package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.in.rest;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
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

import com.labcqrs.javaspringcqrs.command.application.BatchReplayHandler;
import com.labcqrs.javaspringcqrs.command.application.QuarantineQuery;
import com.labcqrs.javaspringcqrs.command.application.ReplayHandler;
import com.labcqrs.javaspringcqrs.command.application.exception.PayloadCorrectionException;
import com.labcqrs.javaspringcqrs.command.application.exception.QuarantineUnavailableException;
import com.labcqrs.javaspringcqrs.command.application.exception.ReplayUnavailableException;
import com.labcqrs.javaspringcqrs.command.application.port.out.QuarantineSource;
import com.labcqrs.javaspringcqrs.command.application.port.out.ReplayLease;
import com.labcqrs.javaspringcqrs.command.application.port.out.ReplayReservations;
import com.labcqrs.javaspringcqrs.command.application.port.out.ReplayOutbox;
import com.labcqrs.javaspringcqrs.command.application.port.out.ReplayProjection;
import com.labcqrs.javaspringcqrs.command.infrastructure.adapter.in.rest.handler.QuarantineExceptionHandler;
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

class QuarantineControllerTest {
    private MockMvc mvc(ReplayHandler handler, QuarantineQuery query) {
        return MockMvcBuilders.standaloneSetup(new QuarantineController(handler, query, mock()))
                .setControllerAdvice(new QuarantineExceptionHandler()).build();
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

        mvc.perform(get("/api/v1/quarantine").param("stage", "outbox"))
                .andExpect(status().isServiceUnavailable()).andExpect(content().string(""))
                .andExpect(result -> assertSame(databaseFailure,
                        assertInstanceOf(QuarantineUnavailableException.class, result.getResolvedException()).getCause()));
        var edit = put("/api/v1/quarantine/payload").contentType(MediaType.APPLICATION_JSON).content("""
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
        var replay = post("/api/v1/quarantine/reprocess").contentType(MediaType.APPLICATION_JSON).content("""
                        {"stage":"outbox","sourceId":"2","productKey":"42","replayVersion":0}
                        """);
        var error = assertThrows(ServletException.class, () -> mvc.perform(replay));
        assertSame(failure, error.getCause());
    }

    @Test
    void combinesLocalAndRemoteQuarantinesAndRejectsPartialResults() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var received = new AtomicReference<String>();
        var code = new AtomicInteger(200);
        server.createContext("/internal/quarantine", exchange -> {
            try (exchange) {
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
            var target = new ProjectionReplayClient("http://127.0.0.1:" + server.getAddress().getPort());
            var local = new QuarantinedEvent("outbox", "8", "42", 1L, Instant.EPOCH, 5, "error");
            var query = new QuarantineQuery((productId, offset, limit) -> new QuarantineSlice(List.of(local), 1),
                    target);
            var mvc = mvc(mock(ReplayHandler.class), query);
            var request = get("/api/v1/quarantine").param("productId", "42").param("size", "2");
            mvc.perform(request).andExpect(status().isOk())
                    .andExpect(jsonPath("$.content[0].stage").value("outbox"))
                    .andExpect(jsonPath("$.content[1].stage").value("projection"))
                    .andExpect(jsonPath("$.content[1].replayVersion").value(2))
                    .andExpect(jsonPath("$.totalElements").value(2))
                    .andExpect(jsonPath("$.totalPages").value(1));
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
        var code = new AtomicInteger(204);
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/internal/quarantine/payload", exchange -> {
            try (exchange) {
                received.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
                exchange.sendResponseHeaders(exchange.getRequestMethod().equals("PUT") ? code.get() : 405, -1);
            }
        });
        server.start();
        try {
            var target = new ProjectionReplayClient("http://127.0.0.1:" + server.getAddress().getPort());
            var outbox = mock(ReplayOutbox.class);
            var mvc = mvc(new ReplayHandler(outbox, target), mock(QuarantineQuery.class));
            var body = """
                    {"stage":"projection","sourceId":"tp-query:0:6","productKey":"42","replayVersion":4,
                     "payload":{"id":7,"productId":42,"userName":"Ana","rating":5}}
                    """;
            var edit = put("/api/v1/quarantine/payload").contentType(MediaType.APPLICATION_JSON).content(body);
            mvc.perform(edit).andExpect(status().isOk())
                    .andExpect(jsonPath("$.replayVersion").value(5))
                    .andExpect(jsonPath("$.sourceId").value("tp-query:0:6"))
                    .andExpect(jsonPath("$.payload").doesNotExist());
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
    void rejectsUnexpectedProjectionSelectionsAndCounts() throws Exception {
        var response = new AtomicReference<>("[]");
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/internal/quarantine/reprocess/", exchange -> {
            try (exchange) {
                var bytes = response.get().getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, bytes.length);
                exchange.getResponseBody().write(bytes);
            }
        });
        server.start();
        try {
            var target = new ProjectionReplayClient("http://127.0.0.1:" + server.getAddress().getPort());
            var projection = new ReplayRequest("projection", "tp-query:0:2", "42", 1L);
            var mapper = JsonMapper.builder().build();
            response.set(mapper.writeValueAsString(List.of(projection)));
            assertEquals(List.of(projection), target.candidates(null, "tp-query:0:3"));
            assertThrows(QuarantineUnavailableException.class, () -> target.candidates(43, null));
            assertThrows(QuarantineUnavailableException.class, () -> target.candidates(42, "tp-query:0:2"));
            for (String json : List.of("null", "[null]", mapper.writeValueAsString(
                    List.of(new ReplayRequest("outbox", "8", "42", 1L))))) {
                response.set(json);
                assertThrows(QuarantineUnavailableException.class, () -> target.candidates(null, null));
            }
            for (String count : List.of("null", "-1", "2")) {
                response.set(count);
                assertThrows(ReplayUnavailableException.class, () -> target.requeueBatch(List.of(projection)));
            }
        } finally {
            server.stop(0);
        }
    }

    @Test
    void releasesFailedExecutionAndSelectsAgainAfterProjectionFailure() throws Exception {
        var mapper = JsonMapper.builder().build();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var pageReads = new AtomicInteger();
        var sends = new AtomicInteger();
        var received = new AtomicReference<String>();
        var remote = new ReplayRequest("projection", "tp-query:0:1", "42", 2L);
        var local = new ReplayRequest("outbox", "21", "42", 3L);
        server.createContext("/internal/quarantine/reprocess/candidates", exchange -> {
            try (exchange) {
                pageReads.incrementAndGet();
                var body = mapper.writeValueAsBytes(List.of(remote));
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
            }
        });
        server.createContext("/internal/quarantine/reprocess/batch", exchange -> {
            try (exchange) {
                received.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(sends.incrementAndGet() == 1 ? 503 : 200, 1);
                exchange.getResponseBody().write('1');
            }
        });
        server.start();
        try {
            var target = new ProjectionReplayClient("http://127.0.0.1:" + server.getAddress().getPort());
            var outbox = mock(ReplayOutbox.class);
            var batches = mock(ReplayReservations.class);
            when(outbox.candidates(42, null)).thenReturn(List.of(local)).thenReturn(List.of());
            when(outbox.requeueBatch(List.of(local))).thenReturn(1);
            var first = mock(ReplayLease.class);
            var second = mock(ReplayLease.class);
            when(batches.open()).thenReturn(first, second);
            when(first.reserve(any())).thenAnswer(call -> call.getArgument(0));
            when(second.reserve(any())).thenAnswer(call -> call.getArgument(0));
            var handler = new BatchReplayHandler(batches, outbox, target);
            var mvc = MockMvcBuilders.standaloneSetup(new QuarantineController(mock(), mock(), handler))
                    .setControllerAdvice(new QuarantineExceptionHandler()).build();
            var request = post("/api/v1/quarantine/reprocess/batch").header("Idempotency-Key", "key")
                    .contentType(MediaType.APPLICATION_JSON).content("{\"productId\":42}");
            mvc.perform(request).andExpect(status().isServiceUnavailable());
            verify(first).close();
            mvc.perform(request).andExpect(status().isAccepted()).andExpect(jsonPath("$.selected").value(1))
                    .andExpect(jsonPath("$.requeued").value(1)).andExpect(jsonPath("$.skipped").value(0));
            verify(batches, times(2)).open();
            verify(second).close();
            verify(outbox).requeueBatch(List.of(local));
            assertEquals(2, pageReads.get());
            assertEquals(2, sends.get());
            assertEquals(mapper.writeValueAsString(List.of(remote)), received.get());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void forwardsOnlyReplayIdentityAndHandlesUnavailableQuery() throws Exception {
        var mapper = JsonMapper.builder().build();
        var received = new AtomicReference<ReplayRequest>();
        var code = new AtomicInteger(202);
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/internal/quarantine/reprocess", exchange -> {
            try (exchange) {
                received.set(mapper.readValue(exchange.getRequestBody(), ReplayRequest.class));
                exchange.sendResponseHeaders(code.get(), -1);
            }
        });
        server.start();
        try {
            var target = new ProjectionReplayClient("http://127.0.0.1:" + server.getAddress().getPort());
            var outbox = mock(ReplayOutbox.class);
            var mvc = mvc(new ReplayHandler(outbox, target), mock(QuarantineQuery.class));
            var request = new ReplayRequest("projection", "tp-query:0:111", "42", 3L);
            var replay = post("/api/v1/quarantine/reprocess").contentType(MediaType.APPLICATION_JSON)
                    .content(mapper.writeValueAsString(request));
            mvc.perform(replay).andExpect(status().isAccepted());
            assertEquals(request, received.get());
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
