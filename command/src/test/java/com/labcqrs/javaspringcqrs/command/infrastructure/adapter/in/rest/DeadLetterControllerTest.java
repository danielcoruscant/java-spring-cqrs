package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.in.rest;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import com.labcqrs.javaspringcqrs.command.application.QuarantineQuery;
import com.labcqrs.javaspringcqrs.command.application.ReplayHandler;
import com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.http.ProjectionReplayClient;
import com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox.OutboxReplay;
import com.labcqrs.javaspringcqrs.common.delivery.QuarantineSlice;
import com.labcqrs.javaspringcqrs.common.delivery.QuarantinedEvent;
import com.labcqrs.javaspringcqrs.common.delivery.ReplayRequest;
import com.sun.net.httpserver.HttpServer;

import tools.jackson.databind.json.JsonMapper;

class DeadLetterControllerTest {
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
                    target::fetch);
            var mvc = MockMvcBuilders.standaloneSetup(new DeadLetterController(mock(ReplayHandler.class),
                    query, "test")).build();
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
            mvc.perform(request).andExpect(status().isServiceUnavailable());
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
            var outbox = mock(OutboxReplay.class);
            var mvc = MockMvcBuilders.standaloneSetup(new DeadLetterController(
                    new ReplayHandler(outbox, target), mock(QuarantineQuery.class), "test")).build();
            var request = new ReplayRequest("projection", "tp-query:0:111", "42", 3L);
            var replay = post("/api/v1/dlt/reprocess").header("Authorization", "Bearer test")
                    .contentType(MediaType.APPLICATION_JSON).content(mapper.writeValueAsString(request));
            mvc.perform(replay).andExpect(status().isAccepted());
            assertEquals(request, received.get());
            assertEquals("Bearer test", auth.get());
            code.set(204);
            mvc.perform(replay).andExpect(status().isNoContent());
            code.set(500);
            mvc.perform(replay).andExpect(status().isServiceUnavailable());
            code.set(200);
            mvc.perform(replay).andExpect(status().isServiceUnavailable());
            verifyNoInteractions(outbox);
        } finally {
            server.stop(0);
        }
    }
}
