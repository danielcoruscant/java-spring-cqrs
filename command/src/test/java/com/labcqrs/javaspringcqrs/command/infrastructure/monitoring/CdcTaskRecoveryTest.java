package com.labcqrs.javaspringcqrs.command.infrastructure.monitoring;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.transaction.support.TransactionTemplate;

import com.sun.net.httpserver.HttpServer;

import jakarta.persistence.EntityManager;
import tools.jackson.databind.ObjectMapper;

@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:h2:mem:cdc;MODE=MySQL;NON_KEYWORDS=VALUE",
        "spring.datasource.username=sa", "spring.datasource.password=",
        "spring.jpa.hibernate.ddl-auto=create-drop", "outbox.publisher.strategy=cdc",
        "spring.kafka.listener.auto-startup=false", "outbox.scheduling.enabled=false"
})
@ExtendWith(OutputCaptureExtension.class)
class CdcTaskRecoveryTest {
    private static final Instant START = Instant.parse("2026-01-01T00:00:00Z");
    private static final String PATH = "/connectors/cqrs-outbox/";
    @Autowired TransactionTemplate transactions;
    @Autowired EntityManager entities;
    @Autowired JdbcTemplate db;
    @Autowired ObjectMapper mapper;
    private final List<String> posts = new CopyOnWriteArrayList<>();
    private final List<String> alerts = new CopyOnWriteArrayList<>();
    private volatile String connector = "RUNNING";
    private volatile String tasks = """
            [{"id":0,"state":"RUNNING"},{"id":1,"state":"FAILED","trace":"sensitive"}]
            """;
    private volatile int statusCode = 200;
    private volatile int restartCode = 202;
    private volatile int alertCode = 204;
    private HttpServer server;
    private String url;
    private CdcTaskRecovery recovery;

    @BeforeEach
    void setup() throws IOException {
        db.update("DELETE FROM cdc_task_recovery");
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(PATH + "status", exchange -> {
            try (exchange) {
                var json = """
                        {"connector":{"state":"%s"},"tasks":%s}
                        """.formatted(connector, tasks).getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(statusCode, json.length);
                exchange.getResponseBody().write(json);
            }
        });
        server.createContext(PATH + "restart", exchange -> {
            try (exchange) {
                posts.add(exchange.getRequestMethod() + " " + exchange.getRequestURI());
                boolean json = "application/json".equals(exchange.getRequestHeaders().getFirst("Content-Type"));
                exchange.sendResponseHeaders(json ? restartCode : 415, -1);
            }
        });
        server.createContext("/alerts", exchange -> {
            try (exchange) {
                alerts.add(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
                exchange.sendResponseHeaders(alertCode, -1);
            }
        });
        server.start();
        url = "http://127.0.0.1:" + server.getAddress().getPort();
        recovery = replica();
    }

    private CdcTaskRecovery replica() {
        return new CdcTaskRecovery(new KafkaConnectClient(url), transactions, entities, 2, 1000, 3000, 5000, url + "/alerts");
    }

    @AfterEach
    void close() {
        server.stop(0);
    }

    private CdcRecoveryIncident incident() {
        return transactions.execute(tx -> entities.find(CdcRecoveryIncident.class, "cqrs-outbox"));
    }

    private void check(int ms) {
        recovery.check(START.plusMillis(ms));
    }

    @Test
    void boundsJitterCountsRejectedRequestsAndAlertsOnceOnExhaustion(CapturedOutput output) {
        check(0);
        var first = incident().getNextAttemptAt();
        assertTrue(!first.isBefore(START.plusMillis(500)) && !first.isAfter(START.plusMillis(1000)));
        check(499);
        assertTrue(posts.isEmpty());
        restartCode = 409;
        check(1000);
        var second = incident().getNextAttemptAt();
        assertTrue(!second.isBefore(START.plusMillis(2000)) && !second.isAfter(START.plusMillis(3000)));
        check(1999);
        assertEquals(1, posts.size());
        restartCode = 202;
        recovery = replica();
        check(3000);
        assertEquals(2, incident().getAttempts());
        assertFalse(incident().isExhausted());
        var last = incident().getNextAttemptAt();
        assertTrue(!last.isBefore(START.plusMillis(4500)) && !last.isAfter(START.plusMillis(6000)));
        check(6000);
        replica().check(START.plusSeconds(600));
        assertTrue(incident().isExhausted());
        var path = "POST " + PATH + "restart?includeTasks=true&onlyFailed=true";
        assertEquals(List.of(path, path), posts);
        assertEquals(List.of("DETECTED", "EXHAUSTED"),
                alerts.stream().map(json -> mapper.readTree(json).path("event").asString()).toList());
        assertFalse(alerts.toString().contains("sensitive"));
        assertTrue(output.getAll().contains("restart unconfirmed"));
        assertTrue(output.getAll().contains("restart accepted"));
        assertTrue(output.getAll().lines().anyMatch(l -> l.contains("ERROR") && l.contains("EXHAUSTED")));
    }

    @Test
    void onlyContinuousHealthyObservationsRearmTheBudget() {
        check(0);
        check(1000);
        check(3000);
        check(6000);
        tasks = "[{\"state\":\"RUNNING\"}]";
        check(7000);
        statusCode = 503;
        check(10000);
        statusCode = 200;
        check(13000);
        tasks = "[{\"state\":\"FAILED\"}]";
        check(14000);
        assertTrue(incident().isExhausted());
        tasks = "[{\"state\":\"RUNNING\"}]";
        check(15000);
        check(19999);
        assertTrue(incident().isExhausted());
        check(20000);
        assertTrue(db.queryForList("SELECT * FROM cdc_task_recovery").isEmpty());
        assertTrue(alerts.getLast().contains("RECOVERED"));
        tasks = "[{\"state\":\"FAILED\"}]";
        check(21000);
        assertEquals(0, incident().getAttempts());
        assertEquals(2, posts.size());
    }

    @Test
    void ignoresAdministrativeAndUnknownStatesEvenWithAnOverdueAttempt() {
        for (var state : List.of("PAUSED", "STOPPED", "FAILED", "RESTARTING")) {
            connector = state;
            recovery.check();
        }
        assertTrue(alerts.isEmpty());
        connector = "RUNNING";
        check(0);
        for (var state : List.of("[]", "null", "[{}]", "[{\"state\":\"RESTARTING\"}]", "malformed")) {
            tasks = state;
            check(3000);
        }
        assertTrue(posts.isEmpty());
        assertEquals(0, incident().getAttempts());
    }

    @Test
    void reservationSerializesReplicasEvenWhenWebhookFails(CapturedOutput output) throws Exception {
        alertCode = 500;
        check(0);
        var start = new CyclicBarrier(2);
        var other = replica();
        try (var pool = Executors.newFixedThreadPool(2)) {
            var a = pool.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                check(1000);
                return null;
            });
            var b = pool.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                other.check(START.plusSeconds(1));
                return null;
            });
            a.get(10, TimeUnit.SECONDS);
            b.get(10, TimeUnit.SECONDS);
        }
        assertEquals(1, posts.size());
        assertEquals(1, incident().getAttempts());
        assertTrue(output.getAll().contains("webhook unavailable"));
    }

    @Test
    void skipsRestartIfReservationCannotCommit(CapturedOutput output) {
        check(0);
        TransactionTemplate unavailable = mock();
        when(unavailable.execute(any())).thenThrow(new TransactionSystemException("commit failed"));
        recovery = new CdcTaskRecovery(new KafkaConnectClient(url), unavailable, entities, 2, 1000, 3000, 5000, "");
        check(1000);
        assertTrue(posts.isEmpty());
        assertEquals(0, incident().getAttempts());
        assertTrue(output.getAll().contains("reservation unavailable"));
    }

    @Test
    void validatesStabilityAndSupportsLogOnlyAlerts() {
        var client = new KafkaConnectClient(url);
        assertThrows(IllegalArgumentException.class, () ->
                new CdcTaskRecovery(client, transactions, entities, 2, 1000, 3000, 0, ""));
        recovery = new CdcTaskRecovery(client, transactions, entities, 2, 1000, 3000, 5000, "");
        check(0);
        check(1000);
        assertEquals(1, posts.size());
        assertTrue(alerts.isEmpty());
    }
}
