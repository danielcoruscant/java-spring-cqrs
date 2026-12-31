package com.labcqrs.javaspringcqrs.command.infrastructure.monitoring;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentMatchers;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;

import com.sun.net.httpserver.HttpServer;

@ExtendWith(OutputCaptureExtension.class)
class CdcMonitorTest {
    private final JdbcClient db = mock();
    private final JdbcClient.MappedQuerySpec<PendingConfirmations> pending = mock();
    private final JdbcClient.MappedQuerySpec<BinlogFile> files = mock();
    private HttpServer server;
    private CdcMonitor monitor;

    @BeforeEach
    void setup() throws IOException {
        JdbcClient.StatementSpec count = mock();
        JdbcClient.StatementSpec logs = mock();
        when(db.sql(startsWith("SELECT COUNT"))).thenReturn(count);
        when(db.sql("SHOW BINARY LOGS")).thenReturn(logs);
        when(count.query(ArgumentMatchers.<RowMapper<PendingConfirmations>>any())).thenReturn(pending);
        when(logs.query(ArgumentMatchers.<RowMapper<BinlogFile>>any())).thenReturn(files);
        when(pending.single()).thenReturn(new PendingConfirmations(0, 0));
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.start();
        monitor = new CdcMonitor(db, new KafkaConnectClient("http://127.0.0.1:" + server.getAddress().getPort()),
                100, 10, 60);
    }

    @AfterEach
    void close() {
        server.stop(0);
    }

    private void respond(String endpoint, String json) {
        server.createContext("/connectors/cqrs-outbox/" + endpoint, exchange -> {
            try (exchange) {
                var bytes = json.getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, bytes.length);
                exchange.getResponseBody().write(bytes);
            }
        });
    }

    private void running(String offsets) {
        respond("status", """
                {"connector":{"state":"RUNNING"},"tasks":[{"state":"RUNNING"}]}
                """);
        respond("offsets", offsets);
    }

    @Test
    void measuresCheckpointAcrossRotatedFilesAndReportsAge(CapturedOutput output) {
        running("""
                {"offsets":[{"offset":{"file":"bin.2","pos":125,"ts_sec":1}}]}
                """);
        when(files.list()).thenReturn(List.of(new BinlogFile("bin.1", 900), new BinlogFile("bin.2", 200),
                new BinlogFile("bin.3", 50)));
        when(pending.single()).thenReturn(new PendingConfirmations(1, 61));
        monitor.check();
        assertTrue(output.getAll().lines().anyMatch(l -> l.contains("WARN") && l.contains("binlog_lag_bytes=125")));
        assertTrue(output.getAll().lines().anyMatch(l -> l.contains("WARN") && l.contains("oldest_unconfirmed_seconds=61")));
    }

    @Test
    void missingOrInvalidPositionIsNotZeroLag(CapturedOutput output) {
        running("""
                {"offsets":[{"offset":{"file":"expired","pos":15}}]}
                """);
        var current = List.of(new BinlogFile("bin.2", 10));
        when(files.list()).thenReturn(current);
        monitor.check();
        assertTrue(output.getAll().contains("outside retained binlogs"));
        assertEquals(-1, BinlogFile.backlog(current, "bin.2", 11));
        assertEquals(-1, BinlogFile.backlog(current, "bin.2", -1));
        assertEquals(0, BinlogFile.backlog(current, "bin.2", 10));
    }

    @Test
    void reportsBacklogEvenWhenConnectIsUnavailable(CapturedOutput output) {
        when(pending.single()).thenReturn(new PendingConfirmations(10, 0));
        monitor.check();
        assertTrue(output.getAll().contains("capture metrics unavailable"));
        assertTrue(output.getAll().lines().anyMatch(l -> l.contains("WARN") && l.contains("unconfirmed=10")));
    }

    @Test
    void reportsFailedTaskEvenWhenMySqlIsUnavailable(CapturedOutput output) {
        respond("status", """
                {"connector":{"state":"RUNNING"},"tasks":[{"state":"FAILED"}]}
                """);
        when(pending.single()).thenThrow(new DataAccessResourceFailureException("offline"));
        monitor.check();
        assertTrue(output.getAll().contains("confirmation metrics unavailable"));
        assertTrue(output.getAll().contains("task=FAILED"));
    }

    @Test
    void detectsMissingCheckpointAndRejectsInvalidThresholds(CapturedOutput output) {
        running("{\"offsets\":[]}");
        monitor.check();
        assertTrue(output.getAll().contains("checkpoint unavailable"));
        assertThrows(IllegalArgumentException.class, () -> new CdcMonitor(db, mock(), -1, 1, 1));
        assertThrows(IllegalArgumentException.class, () -> new CdcMonitor(db, mock(), 1, 0, 1));
        assertThrows(IllegalArgumentException.class, () -> new CdcMonitor(db, mock(), 1, 1, 0));
    }
}
