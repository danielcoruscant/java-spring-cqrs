package com.labcqrs.javaspringcqrs.command;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox.OutboxPublisher;

import tools.jackson.databind.ObjectMapper;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "spring.datasource.url=jdbc:h2:mem:command-test;MODE=MySQL;NON_KEYWORDS=VALUE;DB_CLOSE_DELAY=-1",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.jpa.hibernate.ddl-auto=create-drop",
        "delivery.retry.max-attempts=2",
        "delivery.retry.max-dlt-attempts=2",
        "delivery.retry.initial-delay-ms=30000",
        "delivery.replay.token=admin-test",
        "outbox.scheduling.enabled=false"
})
class CommandApplicationTest {
    private static final String PRODUCT = """
            {"name":"Product","description":"Description","imageUrl":"image","value":10}
            """;

    @Autowired JdbcTemplate db;
    @Autowired ObjectMapper mapper;
    @Autowired OutboxPublisher publisher;
    @MockitoBean KafkaTemplate<String, String> kafka;
    @LocalServerPort int port;

    @BeforeEach
    void clear() {
        db.update("delete from product_creation_requests");
        db.update("delete from pending_dlt_events");
        db.update("delete from reviews");
        db.update("delete from products");
        db.update("delete from outbox_events");
    }

    @Test
    void writesAllCommandsAndOutboxInOrderWithoutContactingKafka() throws Exception {
        assertEquals(400, request("POST", "products", "{}", "invalid-body"));
        assertEquals(201, createProduct());
        int id = db.queryForObject("select id from products", Integer.class);
        assertEquals(200, request("PUT", "products/" + id, PRODUCT.replace("Product", "Updated")));
        assertEquals("Updated", db.queryForObject("select name from products", String.class));
        var review = """
                {"productId":%d,"userName":"User","rating":5}
                """.formatted(id);
        assertEquals(400, request("POST", "reviews", review.replace(":5}", ":6}")));
        assertEquals(201, request("POST", "reviews", review));
        assertEquals(1, db.queryForObject("select count(*) from reviews", Integer.class));
        assertEquals(204, request("DELETE", "products/" + id, ""));
        assertEquals(404, request("POST", "reviews", review));
        assertEquals(0, db.queryForObject("select count(*) from reviews", Integer.class));
        assertEquals(List.of("PRODUCT_CREATED", "PRODUCT_UPDATED", "REVIEW_CREATED", "PRODUCT_DELETED"),
                db.queryForList("select event_type from outbox_events order by id", String.class));
        verifyNoInteractions(kafka);
    }

    @Test
    void replaysOnlyEquivalentProductsAndKeepsKeysAfterPublication() throws Exception {
        String key = "Product-1";
        assertEquals(201, request("POST", "products", PRODUCT, key));
        when(kafka.send(eq("tp-query"), anyString(), anyString()))
                .thenReturn(CompletableFuture.completedFuture(null));
        publisher.publishPending();
        String reordered = """
                {"value":10.00,"imageUrl":"image","description":"Description","name":"Product"}
                """;
        assertEquals(201, request("POST", "products", reordered, key));
        for (String changed : List.of(PRODUCT.replace("Product", "Other"),
                PRODUCT.replace("Description", "Other"), PRODUCT.replace("\"image\"", "\"other\""),
                PRODUCT.replace(":10", ":11"))) {
            assertEquals(409, request("POST", "products", changed, key));
        }
        assertEquals(1, db.queryForObject("select count(*) from products", Integer.class));
        assertEquals(0, db.queryForObject("select count(*) from outbox_events", Integer.class));
        assertEquals(201, request("POST", "products", PRODUCT, "product-1"));
        assertEquals(2, db.queryForObject("select count(*) from products", Integer.class));
        assertEquals(2, db.queryForObject("select count(*) from product_creation_requests", Integer.class));
    }

    @Test
    void missingKeyRejectsCreationBeforeAnyWrite() throws Exception {
        assertEquals(400, request("POST", "products", PRODUCT));
        assertEquals(0, db.queryForObject("select count(*) from products", Integer.class));
        assertEquals(0, db.queryForObject("select count(*) from outbox_events", Integer.class));
        assertEquals(0, db.queryForObject("select count(*) from product_creation_requests", Integer.class));
        verifyNoInteractions(kafka);
    }

    @Test
    void invalidKeysDoNotWriteAnything() throws Exception {
        for (String key : List.of("", "a b", "a,b", "x".repeat(129))) {
            assertEquals(400, request("POST", "products", PRODUCT, key));
        }
        assertEquals(400, request("POST", "products", PRODUCT, "one", "two"));
        assertEquals(0, db.queryForObject("select count(*) from products", Integer.class));
        assertEquals(0, db.queryForObject("select count(*) from product_creation_requests", Integer.class));
        assertEquals(201, request("POST", "products", PRODUCT, "x".repeat(128)));
    }

    @Test
    void outboxFailureRollsBackProductAndKey() throws Exception {
        db.execute("alter table outbox_events add constraint reject_event check (product_id < 0)");
        try {
            assertEquals(500, request("POST", "products", PRODUCT, "retry"));
            assertEquals(0, db.queryForObject("select count(*) from product_creation_requests", Integer.class));
            assertEquals(0, db.queryForObject("select count(*) from products", Integer.class));
            assertEquals(0, db.queryForObject("select count(*) from outbox_events", Integer.class));
        } finally {
            db.execute("alter table outbox_events drop constraint reject_event");
        }
        assertEquals(201, request("POST", "products", PRODUCT, "retry"));
        assertEquals(1, db.queryForObject("select count(*) from products", Integer.class));
        assertEquals(1, db.queryForObject("select count(*) from outbox_events", Integer.class));
    }

    @Test
    void retriesSameEventAfterBrokerFailureAndRemovesOnlyOnAck() throws Exception {
        assertEquals(201, createProduct());
        var key = db.queryForObject("select id from products", String.class);
        when(kafka.send(eq("tp-query"), eq(key), anyString()))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("offline")))
                .thenReturn(CompletableFuture.completedFuture(null));

        publisher.publishPending();
        publisher.publishPending();
        verify(kafka).send(eq("tp-query"), eq(key), anyString());
        assertEquals(1, db.queryForObject("select attempts from outbox_events", Integer.class));
        db.update("update outbox_events set next_attempt_at = null");
        assertEquals(1, db.queryForObject("select count(*) from outbox_events", Integer.class));
        publisher.publishPending();
        var messages = ArgumentCaptor.forClass(String.class);
        verify(kafka, times(2)).send(eq("tp-query"), eq(key), messages.capture());
        assertEquals(messages.getAllValues().getFirst(), messages.getAllValues().getLast());
        assertEquals(0, db.queryForObject("select count(*) from outbox_events", Integer.class));
    }

    @Test
    void failedHeadIsolatesOnlyItsProductEvenWhenDltIsDown() throws Exception {
        assertEquals(201, createProduct());
        var key = db.queryForObject("select id from products", String.class);
        assertEquals(200, request("PUT", "products/" + key, PRODUCT));
        assertEquals(201, createProduct());
        var healthy = db.queryForObject("select max(id) from products", String.class);
        when(kafka.send(eq("tp-query"), eq(key), anyString()))
                .thenThrow(new IllegalStateException("broker"))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("broker")))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(kafka.send(eq("tp-query"), eq(healthy), anyString())).thenReturn(CompletableFuture.completedFuture(null));
        when(kafka.send(eq("tp-query.DLT"), eq(key), anyString()))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("DLT unavailable")))
                .thenReturn(CompletableFuture.completedFuture(null));

        publisher.publishPending();
        verify(kafka).send(eq("tp-query"), eq(healthy), anyString());
        verify(kafka, never()).send(eq("tp-query.DLT"), eq(key), anyString());
        assertEquals(List.of(1, 0), db.queryForList("select attempts from outbox_events order by id", Integer.class));

        db.update("update outbox_events set next_attempt_at = null");
        publisher.publishPending();
        assertEquals(1, db.queryForObject("select count(*) from outbox_events where dlt_failures=1 "
                + "and dead_lettered_at is null and next_attempt_at is not null", Integer.class));
        db.update("update outbox_events set next_attempt_at = null");
        publisher.publishPending();
        publisher.publishPending();
        assertEquals(1, db.queryForObject("select count(*) from outbox_events where dead_lettered_at is not null",
                Integer.class));
        verify(kafka, times(2)).send(eq("tp-query"), eq(key), anyString());
        var letters = ArgumentCaptor.forClass(String.class);
        verify(kafka, times(2)).send(eq("tp-query.DLT"), eq(key), letters.capture());
        assertEquals(letters.getAllValues().getFirst(), letters.getAllValues().getLast());
        assertTrue(letters.getValue().contains("PRODUCT_CREATED"));

        var source = db.queryForObject("select id from outbox_events where dead_lettered_at is not null", Long.class);
        var page = mapper.readTree(list("stage=outbox&productId=" + key, "admin-test").body());
        assertEquals(1, page.get("totalElements").asInt());
        assertEquals(1, page.get("totalPages").asInt());
        assertEquals(0, page.get("page").asInt());
        assertEquals(20, page.get("size").asInt());
        var item = page.get("content").get(0);
        assertEquals("outbox", item.get("stage").asString());
        assertEquals(source.toString(), item.get("sourceId").asString());
        assertEquals(key, item.get("productKey").asString());
        assertEquals(0, item.get("replayVersion").asInt());
        assertEquals(2, item.get("attempts").asInt());
        assertEquals("java.lang.IllegalStateException", item.get("error").asString());
        assertFalse(item.has("payload"));
        var body = mapper.writeValueAsString(item);
        assertEquals(401, request("POST", "dlt/reprocess", body));
        assertEquals(204, replay(body.replace(
                "\"productKey\":\"" + key + "\"", "\"productKey\":\"999\"")));
        assertEquals(202, replay(body));
        assertEquals(204, replay(body));
        assertEquals(0, mapper.readTree(list("stage=outbox", "admin-test").body()).get("totalElements").asInt());
        assertEquals(1, db.queryForObject("select replay_version from outbox_events where id=?", Integer.class, source));
        assertEquals(0, db.queryForObject("select attempts+dlt_failures from outbox_events where id=?", Integer.class, source));
        publisher.publishPending();
        var sent = ArgumentCaptor.forClass(String.class);
        verify(kafka, times(4)).send(eq("tp-query"), eq(key), sent.capture());
        assertTrue(sent.getAllValues().get(2).contains("PRODUCT_CREATED"));
        assertTrue(sent.getAllValues().get(3).contains("PRODUCT_UPDATED"));
        assertEquals(sent.getAllValues().get(0), sent.getAllValues().get(2));
        assertEquals(204, replay(body));
        assertEquals(0, db.queryForObject("select count(*) from outbox_events", Integer.class));
    }

    @Test
    void listsUnacknowledgedDltFailureAndReplaysTheOriginalEventOnce() throws Exception {
        assertEquals(201, createProduct());
        String key = db.queryForObject("select id from products", String.class);
        long source = db.queryForObject("select id from outbox_events", Long.class);
        assertEquals(200, request("PUT", "products/" + key, PRODUCT));
        when(kafka.send(eq("tp-query"), eq(key), anyString()))
                .thenThrow(new IllegalStateException("broker"))
                .thenThrow(new IllegalStateException("broker"))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(kafka.send(eq("tp-query.DLT"), eq(key), anyString()))
                .thenReturn(CompletableFuture.failedFuture(new IllegalArgumentException("unavailable")));

        publisher.publishPending();
        db.update("update outbox_events set next_attempt_at = null where id = ?", source);
        publisher.publishPending();
        assertEquals(0, db.queryForObject("select count(*) from pending_dlt_events", Integer.class));
        db.update("update outbox_events set next_attempt_at = null where id = ?", source);
        publisher.publishPending();
        publisher.publishPending();
        verify(kafka, times(2)).send(eq("tp-query.DLT"), eq(key), anyString());
        verify(kafka, times(2)).send(eq("tp-query"), eq(key), anyString());
        assertEquals(source, db.queryForObject("select event_id from pending_dlt_events", Long.class));

        var page = mapper.readTree(list("stage=outbox&productId=" + key, "admin-test").body());
        assertEquals(1, page.get("totalElements").asInt());
        var item = page.get("content").get(0);
        assertFalse(item.hasNonNull("deadLetteredAt"));
        assertFalse(item.has("payload"));
        assertEquals("java.lang.IllegalStateException", item.get("error").asString());
        assertEquals(2, item.get("pendingDlt").get("failures").asInt());
        assertEquals("java.lang.IllegalArgumentException", item.get("pendingDlt").get("error").asString());
        assertTrue(item.get("pendingDlt").hasNonNull("since"));
        var body = mapper.writeValueAsString(item);
        assertEquals(401, request("POST", "dlt/reprocess", body));
        assertEquals(202, replay(body));
        assertEquals(204, replay(body));
        assertEquals(0, db.queryForObject("select count(*) from pending_dlt_events", Integer.class));
        publisher.publishPending();
        var messages = ArgumentCaptor.forClass(String.class);
        verify(kafka, times(4)).send(eq("tp-query"), eq(key), messages.capture());
        assertEquals(messages.getAllValues().getFirst(), messages.getAllValues().get(2));
        assertTrue(messages.getAllValues().getLast().contains("PRODUCT_UPDATED"));
        assertEquals(0, db.queryForObject("select count(*) from outbox_events", Integer.class));
    }

    @Test
    void repairsCorruptHeadOnlyAndRequiresNewVersionToPublish() throws Exception {
        assertEquals(201, createProduct());
        var key = db.queryForObject("select id from products", String.class);
        var source = db.queryForObject("select id from outbox_events", Long.class);
        var body = """
                {"stage":"outbox","sourceId":"%d","productKey":"%s","replayVersion":0,
                 "payload":{"id":%s,"name":"Fixed","description":"Cup","imageUrl":"image","value":10.25}}
                """.formatted(source, key, key);
        assertEquals(409, correct(body, "admin-test").statusCode());
        assertEquals(200, request("PUT", "products/" + key, PRODUCT));
        db.update("update outbox_events set dead_lettered_at=current_timestamp, attempts=2, payload='{bad'");
        var second = db.queryForObject("select max(id) from outbox_events", Long.class);
        assertEquals(409, correct(body.replace("\"sourceId\":\"" + source, "\"sourceId\":\"" + second),
                "admin-test").statusCode());
        assertEquals(401, correct(body, "wrong").statusCode());
        assertEquals(401, request("PUT", "dlt/payload", body));
        assertEquals(400, correct(body.replace("\"replayVersion\":0,", ""), "admin-test").statusCode());
        assertEquals(400, correct(body.replace("\"id\":" + key, "\"id\":0"), "admin-test").statusCode());
        assertEquals("{bad", db.queryForObject("select payload from outbox_events where id=?", String.class, source));

        var response = correct(body, "admin-test");
        assertEquals(200, response.statusCode());
        assertEquals("no-store", response.headers().firstValue("Cache-Control").orElseThrow());
        var next = mapper.readTree(response.body());
        assertEquals(4, next.size());
        assertEquals(1L, next.get("replayVersion").asLong());
        assertEquals(409, correct(body, "admin-test").statusCode());
        assertEquals(204, replay(body));
        assertEquals(2, db.queryForObject("select attempts from outbox_events where id=?", Integer.class, source));
        assertEquals("{bad", db.queryForObject("select payload from outbox_events where id=?", String.class, second));
        publisher.publishPending();
        verifyNoInteractions(kafka);

        when(kafka.send(eq("tp-query"), eq(key), anyString())).thenReturn(CompletableFuture.completedFuture(null));
        assertEquals(202, replay(response.body()));
        publisher.publishPending();
        var message = ArgumentCaptor.forClass(String.class);
        verify(kafka).send(eq("tp-query"), eq(key), message.capture());
        var event = mapper.readTree(message.getValue());
        assertEquals(source, event.get("eventId").asLong());
        assertEquals("PRODUCT_CREATED", event.get("eventType").asString());
        assertEquals(mapper.readTree(body).get("payload"), event.get("payload"));
        assertEquals(409, correct(body, "admin-test").statusCode());
    }

    private HttpResponse<String> correct(String body, String token) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/api/v1/dlt/payload"))
                .header("Content-Type", "application/json").header("Authorization", "Bearer " + token)
                .PUT(HttpRequest.BodyPublishers.ofString(body)).build();
        try (var client = HttpClient.newHttpClient()) {
            return client.send(request, HttpResponse.BodyHandlers.ofString());
        }
    }

    @Test
    void integrityFailureDuringCorrectionCommitRollsBackAndIsNotAnOutage() throws Exception {
        assertEquals(201, createProduct());
        var key = db.queryForObject("select id from products", String.class);
        var source = db.queryForObject("select id from outbox_events", Long.class);
        var original = db.queryForObject("select payload from outbox_events", String.class);
        db.update("update outbox_events set dead_lettered_at=current_timestamp");
        var edit = """
                {"stage":"outbox","sourceId":"%d","productKey":"%s","replayVersion":0,
                 "payload":{"id":%s,"name":"Fixed","description":"Cup","imageUrl":"image","value":10.25}}
                """.formatted(source, key, key);
        db.execute("alter table outbox_events add constraint reject_edit check (replay_version = 0)");
        try {
            assertEquals(500, correct(edit, "admin-test").statusCode());
            assertEquals(original, db.queryForObject("select payload from outbox_events", String.class));
            assertEquals(0L, db.queryForObject("select replay_version from outbox_events", Long.class));
        } finally {
            db.execute("alter table outbox_events drop constraint reject_edit");
        }
        assertEquals(200, correct(edit, "admin-test").statusCode());
    }

    @Test
    void correctionPreservesReviewIdAndChecksPayloadCapacity() throws Exception {
        assertEquals(201, createProduct());
        var key = db.queryForObject("select id from products", String.class);
        when(kafka.send(eq("tp-query"), eq(key), anyString())).thenReturn(CompletableFuture.completedFuture(null));
        publisher.publishPending();
        var review = """
                {"productId":%s,"userName":"Ana","rating":4}
                """.formatted(key);
        assertEquals(201, request("POST", "reviews", review));
        var source = db.queryForObject("select id from outbox_events", Long.class);
        var payload = db.queryForObject("select payload from outbox_events", String.class);
        var id = mapper.readTree(payload).get("id").asInt();
        db.update("update outbox_events set dead_lettered_at=current_timestamp");
        var edit = """
                {"stage":"outbox","sourceId":"%d","productKey":"%s","replayVersion":0,
                 "payload":{"id":%d,"productId":%s,"userName":"Ana","rating":5}}
                """.formatted(source, key, id, key);
        assertEquals(400, correct(edit.replace("\"id\":" + id, "\"id\":" + (id + 1)), "admin-test").statusCode());
        assertEquals(400, correct(edit.replace("Ana", "x".repeat(65_536)), "admin-test").statusCode());
        assertEquals(payload, db.queryForObject("select payload from outbox_events", String.class));
        db.update("update outbox_events set payload='{broken'");
        assertEquals(200, correct(edit, "admin-test").statusCode());
        assertEquals(mapper.readTree(edit).get("payload"),
                mapper.readTree(db.queryForObject("select payload from outbox_events", String.class)));
    }

    @Test
    void quarantinesCorruptOutboxPayloadEvenWhenJsonParsingFails() throws Exception {
        assertEquals(201, createProduct());
        var key = db.queryForObject("select id from products", String.class);
        db.update("update outbox_events set payload = '{broken'");
        when(kafka.send(eq("tp-query.DLT"), eq(key), anyString()))
                .thenReturn(CompletableFuture.completedFuture(null));
        publisher.publishPending();
        db.update("update outbox_events set next_attempt_at=null");
        publisher.publishPending();
        var letter = ArgumentCaptor.forClass(String.class);
        verify(kafka).send(eq("tp-query.DLT"), eq(key), letter.capture());
        verify(kafka, never()).send(eq("tp-query"), anyString(), anyString());
        assertTrue(letter.getValue().contains("{broken"));

        var source = db.queryForObject("select id from outbox_events", Long.class);
        var legacy = """
                {"stage":"outbox","sourceId":"%d","productKey":"%s"}
                """.formatted(source, key);
        assertEquals(202, replay(legacy));
        publisher.publishPending();
        assertEquals(204, replay(legacy));
        assertEquals(1, db.queryForObject("select attempts from outbox_events", Integer.class));
        db.update("update outbox_events set next_attempt_at=null");
        publisher.publishPending();
        verify(kafka, times(2)).send(eq("tp-query.DLT"), eq(key), letter.capture());
        assertTrue(letter.getValue().contains("\"replayVersion\":1"));
        assertEquals(204, replay(legacy));
        assertEquals(202, replay(legacy.replace("}", ",\"replayVersion\":1}")));
    }

    @Test
    void rejectsInvalidReplayRequestsAndOnlyReleasesQuarantinedHeads() throws Exception {
        assertEquals(400, replay("{}"));
        assertEquals(400, replay("""
                {"stage":"outbox","sourceId":"tp-query:0:1","productKey":"1"}
                """));
        assertEquals(201, createProduct());
        var product = db.queryForObject("select id from products", Integer.class);
        assertEquals(200, request("PUT", "products/" + product, PRODUCT));
        var id = db.queryForObject("select max(id) from outbox_events", Long.class);
        db.update("update outbox_events set dead_lettered_at=current_timestamp where id=?", id);
        assertEquals(204, replay("""
                {"stage":"outbox","sourceId":"%d","productKey":"%d","replayVersion":0}
                """.formatted(id, product)));
        assertEquals(1, db.queryForObject("select count(*) from outbox_events where dead_lettered_at is not null",
                Integer.class));
        verifyNoInteractions(kafka);
    }

    @Test
    void listsOnlyConfirmedQuarantinesInStableOrder() throws Exception {
        assertEquals(401, list("stage=outbox", "wrong").statusCode());
        for (var bad : List.of("stage=bad", "page=-1", "size=101", "productId=0", "productKey=3&productId=2")) {
            assertEquals(400, list(bad, "admin-test").statusCode());
        }
        for (int i = 0; i < 3; i++) {
            assertEquals(201, createProduct());
        }
        var products = db.queryForList("select id from products order by id", Integer.class);
        db.update("update outbox_events set dead_lettered_at=current_timestamp where product_id <> ?", products.getLast());
        var response = list("stage=outbox&page=1&size=1", "admin-test");
        assertEquals(200, response.statusCode());
        assertEquals("no-store", response.headers().firstValue("Cache-Control").orElseThrow());
        var page = mapper.readTree(response.body());
        assertEquals(2, page.get("totalElements").asInt());
        assertEquals(2, page.get("totalPages").asInt());
        assertEquals(products.getFirst().toString(), page.get("content").get(0).get("productKey").asString());
        var pending = list("stage=outbox&productKey=" + products.getLast(), "admin-test");
        assertEquals(0, mapper.readTree(pending.body()).get("totalElements").asInt());
        verifyNoInteractions(kafka);
    }

    private HttpResponse<String> list(String params, String token) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/api/v1/dlt?" + params))
                .header("Authorization", "Bearer " + token).GET().build();
        try (var client = HttpClient.newHttpClient()) {
            return client.send(request, HttpResponse.BodyHandlers.ofString());
        }
    }

    private int replay(String body) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/api/v1/dlt/reprocess"))
                .header("Content-Type", "application/json").header("Authorization", "Bearer admin-test")
                .POST(HttpRequest.BodyPublishers.ofString(body)).build();
        try (var client = HttpClient.newHttpClient()) {
            return client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
        }
    }

    @Test
    void hasCommandConfigurationOnly() throws Exception {
        var properties = new YamlPropertySourceLoader().load("application",
                new ClassPathResource("application.yaml")).getFirst();
        assertEquals(8080, properties.getProperty("server.port"));
        assertEquals("jdbc:mysql://localhost:3306/command", properties.getProperty("spring.datasource.url"));
        assertFalse(properties.containsProperty("spring.mongodb.uri"));
    }

    private int createProduct() throws Exception {
        return request("POST", "products", PRODUCT, UUID.randomUUID().toString());
    }

    private int request(String method, String path, String body, String... keys) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/api/v1/" + path))
                .header("Content-Type", "application/json")
                .method(method, HttpRequest.BodyPublishers.ofString(body));
        for (String key : keys) {
            request.header("Idempotency-Key", key);
        }
        try (var client = HttpClient.newHttpClient()) {
            return client.send(request.build(), HttpResponse.BodyHandlers.discarding()).statusCode();
        }
    }
}
