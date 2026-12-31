package com.labcqrs.javaspringcqrs.query.service;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;

import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import com.labcqrs.javaspringcqrs.common.domain.event.ProductEventPayload;
import com.labcqrs.javaspringcqrs.common.domain.event.ReviewEventPayload;
import com.labcqrs.javaspringcqrs.query.consumer.LegacyProjectionQuarantine;
import com.labcqrs.javaspringcqrs.query.domain.Review;
import com.labcqrs.javaspringcqrs.query.repository.ProductRepository;

import tools.jackson.databind.ObjectMapper;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "delivery.retry.max-attempts=3", "delivery.retry.initial-delay-ms=100",
        "delivery.retry.max-delay-ms=300", "projection.poll-delay-ms=50"})
@EmbeddedKafka(partitions = 1, topics = "tp-query",
        bootstrapServersProperty = "spring.kafka.bootstrap-servers")
@DirtiesContext
@Testcontainers(disabledWithoutDocker = true)
class ProductProjectionTest {
    @Container
    @SuppressWarnings("resource") // Testcontainers closes @Container fields automatically.
    static final GenericContainer<?> MONGO = new GenericContainer<>("mongo:latest").withExposedPorts(27017);

    @Autowired ProductProjectionService projection;
    @Autowired ProductRepository reads;
    @LocalServerPort int port;

    @DynamicPropertySource
    static void database(DynamicPropertyRegistry properties) {
        properties.add("spring.mongodb.uri", () -> "mongodb://" + MONGO.getHost() + ":"
                + MONGO.getMappedPort(27017) + "/projection_test");
    }

    @Test
    void projectsKafkaMessagesInOrderAndIgnoresReplays(@Autowired KafkaTemplate<String, String> kafka) {
        var create = """
                {"eventId":10,"eventType":"PRODUCT_CREATED","payload":{"id":99,"name":"First",
                "description":"Product","imageUrl":"image","value":10.50}}
                """;
        var review = """
                {"eventId":11,"eventType":"REVIEW_CREATED","payload":{"productId":99,"id":1,
                "userName":"User","rating":4}}
                """;
        var update = """
                {"eventId":12,"eventType":"PRODUCT_UPDATED","payload":{"id":99,"name":"Updated",
                "description":"Product","imageUrl":"image","value":12.34}}
                """;
        for (var message : List.of(create, review, review, create, update)) {
            kafka.send("tp-query", "99", message).join();
        }

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            var product = reads.findById(99);
            assertTrue(product.isPresent());
            assertEquals("Updated", product.get().name());
            assertEquals(List.of(new Review("1", "User", 4)), product.get().reviews());
        });
    }

    @Test
    void quarantinesOnlyFailedProductThenReplaysInOrder(@Autowired KafkaTemplate<String, String> kafka,
            @Autowired MongoTemplate mongo, @Autowired ObjectMapper mapper) throws Exception {
        var created = """
                {"eventId":50,"eventType":"PRODUCT_CREATED","payload":{"id":55,"name":"First",
                "description":"Product","imageUrl":"image","value":10.50}}
                """;
        var failed = """
                {"eventId":51,"eventType":"REVIEW_CREATED","payload":{"productId":55,"id":9,
                "userName":"User","rating":8}}
                """;
        var update = """
                {"eventId":52,"eventType":"PRODUCT_UPDATED","payload":{"id":55,"name":"After",
                "description":"Product","imageUrl":"image","value":12.34}}
                """;
        kafka.send("tp-query", "55", created).join();
        var source = kafka.send("tp-query", "55", failed).join().getRecordMetadata();
        kafka.send("tp-query", "55", update).join();
        kafka.send("tp-query", "56", created.replace("55", "56")).join();

        var sourceId = "tp-query:0:" + source.offset();
        var head = Query.query(Criteria.where("_id").is(sourceId).and("deadLetteredAt").ne(null));
        await().atMost(Duration.ofSeconds(10)).until(() -> mongo.exists(head, "projection_inbox")
                && reads.findById(56).isPresent());
        assertEquals("First", reads.findById(55).orElseThrow().name());
        assertEquals(2, mongo.count(Query.query(Criteria.where("productKey").is("55")), "projection_inbox"));

        var retained = mongo.findOne(head, Document.class, "projection_inbox");
        assertEquals(failed, retained.getString("message"));
        assertEquals(3, retained.getInteger("attempts"));
        var body = """
                {"stage":"projection","sourceId":"%s","productKey":"55","replayVersion":0}
                """.formatted(sourceId);
        try (var client = HttpClient.newHttpClient()) {
            assertEquals(204, client.send(request(body.replace("55", "56")),
                    HttpResponse.BodyHandlers.discarding()).statusCode());
            var firstReplay = request(body);
            assertEquals(202, client.send(firstReplay, HttpResponse.BodyHandlers.discarding()).statusCode());
            await().atMost(Duration.ofSeconds(10)).until(() -> mongo.exists(head, "projection_inbox"));
            assertEquals(1L, mongo.findOne(head, Document.class, "projection_inbox").getLong("replayVersion"));
            assertEquals(204, client.send(firstReplay, HttpResponse.BodyHandlers.discarding()).statusCode());
            assertEquals("First", reads.findById(55).orElseThrow().name());

            var edit = """
                    {"stage":"projection","sourceId":"%s","productKey":"55","replayVersion":1,
                     "payload":{"id":9,"productId":55,"userName":"User","rating":5}}
                    """.formatted(sourceId);
            assertEquals(400, client.send(correction(edit.replace("\"id\":9", "\"id\":10")),
                    HttpResponse.BodyHandlers.discarding()).statusCode());
            var change = correction(edit);
            var edits = java.util.stream.IntStream.range(0, 6)
                    .mapToObj(i -> client.sendAsync(change, HttpResponse.BodyHandlers.discarding())).toList();
            assertEquals(List.of(204, 409, 409, 409, 409, 409),
                    edits.stream().map(call -> call.join().statusCode()).sorted().toList());
            var saved = mongo.findOne(head, Document.class, "projection_inbox");
            assertEquals(mapper.readTree(failed.replace(":8}", ":5}")), mapper.readTree(saved.getString("message")));
            assertEquals(204, client.send(request(body.replace(":0}", ":1}")),
                    HttpResponse.BodyHandlers.discarding()).statusCode());
            assertEquals("First", reads.findById(55).orElseThrow().name());
            var page = mapper.readTree(list("offset=0&limit=20&productId=55").body());
            assertEquals(1, page.get("totalElements").asInt());
            var item = page.get("content").get(0);
            assertEquals("projection", item.get("stage").asString());
            assertEquals(sourceId, item.get("sourceId").asString());
            assertEquals("55", item.get("productKey").asString());
            assertEquals(2L, item.get("replayVersion").asLong());
            assertEquals(3, item.get("attempts").asInt());
            assertEquals("java.lang.IllegalArgumentException", item.get("error").asString());
            assertTrue(item.hasNonNull("deadLetteredAt"));
            assertEquals(7, item.size());
            var replay = request(mapper.writeValueAsString(item));
            var calls = java.util.stream.IntStream.range(0, 8)
                    .mapToObj(i -> client.sendAsync(replay, HttpResponse.BodyHandlers.discarding())).toList();
            var results = calls.stream().map(call -> call.join().statusCode()).sorted().toList();
            assertEquals(List.of(202, 204, 204, 204, 204, 204, 204, 204), results);
            var after = mapper.readTree(list("offset=0&limit=20&productId=55").body());
            assertEquals(0, after.get("totalElements").asInt());
        }

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            var recovered = reads.findById(55).orElseThrow();
            assertEquals("After", recovered.name());
            assertEquals(List.of(new Review("9", "User", 5)), recovered.reviews());
        });
    }

    @Test
    void holdsAlreadyExhaustedProjectionAndRecoversAfterManualReplay(@Autowired MongoTemplate mongo,
            @Autowired ObjectMapper mapper) throws Exception {
        var original = """
                {"eventId":73,"eventType":"PRODUCT_CREATED","payload":{"id":73,"name":"Retained",
                "description":"Product","imageUrl":"image","value":10.50}}
                """;
        var id = "tp-query:2:73";
        var entries = mongo.getCollection("projection_inbox");
        entries.insertOne(new Document("_id", id).append("productKey", "73").append("offset", 73L)
                .append("attempts", 3).append("lastError", "original")
                .append("message", original).append("nextAttemptAt", new java.util.Date()));
        var pending = Query.query(Criteria.where("_id").is(id).and("deadLetteredAt").ne(null));
        await().atMost(Duration.ofSeconds(10)).until(() -> mongo.exists(pending, "projection_inbox"));
        var stored = entries.find(new Document("_id", id)).first();
        assertEquals(original, stored.getString("message"));
        assertFalse(stored.containsKey("claim"));
        assertNull(stored.get("nextAttemptAt"));
        var page = mapper.readTree(list("offset=0&limit=20&productId=73").body());
        var item = page.get("content").get(0);
        assertTrue(item.hasNonNull("deadLetteredAt"));
        assertFalse(item.has("message"));
        assertEquals("original", item.get("error").asString());
        var replay = request(mapper.writeValueAsString(item));
        try (var client = HttpClient.newHttpClient()) {
            assertEquals(202, client.send(replay, HttpResponse.BodyHandlers.discarding()).statusCode());
            assertEquals(204, client.send(replay, HttpResponse.BodyHandlers.discarding()).statusCode());
        }
        await().atMost(Duration.ofSeconds(10)).until(() -> reads.findById(73).isPresent()
                && entries.countDocuments(new Document("_id", id)) == 0);
    }

    @Test
    void correctionRequiresReadableEnvelopeAndUnclaimedHead(@Autowired MongoTemplate mongo,
            @Autowired ObjectMapper mapper) throws Exception {
        var entries = mongo.getCollection("projection_inbox");
        var id = new Document("_id", "tp-query:2:76");
        var edit = """
                {"stage":"projection","sourceId":"tp-query:2:76","productKey":"76","replayVersion":0,"payload":76}
                """;
        var valid = """
                {"eventType":"PRODUCT_DELETED","trace":"legacy","payload":77}
                """;
        var pending = new java.util.Date();
        entries.insertOne(new Document(id).append("productKey", "76").append("offset", 76L)
                .append("deadLetteredAt", pending).append("claim", "active").append("message", valid));
        try (var client = HttpClient.newHttpClient()) {
            var change = correction(edit);
            var discard = HttpResponse.BodyHandlers.discarding();
            assertEquals(400, client.send(correction(edit.replace("projection", "outbox")
                    .replace("tp-query:2:76", "76")), discard).statusCode());
            assertEquals(409, client.send(change, discard).statusCode());
            entries.updateOne(id, new Document("$unset", new Document("claim", "")));
            for (String broken : List.of("{broken", "{}", valid.replace("PRODUCT_DELETED", "UNKNOWN"),
                    valid.replace("\"trace\"", "\"eventId\""))) {
                entries.updateOne(id, new Document("$set", new Document("message", broken)));
                assertEquals(409, client.send(change, discard).statusCode());
                assertEquals(broken, entries.find(id).first().getString("message"));
            }
            entries.updateOne(id, new Document("$set", new Document("message", valid)));
            assertEquals(204, client.send(change, discard).statusCode());
            assertEquals(409, client.send(change, discard).statusCode());
            var updated = entries.find(id).first();
            assertEquals(1L, updated.getLong("replayVersion"));
            assertEquals(pending, updated.get("deadLetteredAt"));
            assertEquals(mapper.readTree(valid.replace("77", "76")), mapper.readTree(updated.getString("message")));
        } finally {
            entries.deleteOne(id);
        }
    }

    @Test
    void migratesPendingQuarantineWithLegacyTypeHint(@Autowired MongoTemplate mongo,
            @Autowired LegacyProjectionQuarantine migration,
            @Autowired ObjectMapper mapper) throws Exception {
        var records = mongo.getCollection("projection_inbox");
        var id = "tp-query:2:74";
        var pending = new Document("since", new java.util.Date()).append("failures", 3)
                .append("error", "TimeoutException")
                .append("_class", "com.labcqrs.javaspringcqrs.common.delivery.QuarantinedEvent$PendingDlt");
        records.insertOne(new Document("_id", id).append("productKey", "74").append("offset", 74L)
                .append("attempts", 3).append("pendingDlt", pending));
        try {
            migration.migrate();
            migration.migrate();
            var response = list("offset=0&limit=20&productId=74");
            assertEquals(200, response.statusCode());
            var item = mapper.readTree(response.body()).get("content").get(0);
            assertEquals(id, item.get("sourceId").asString());
            assertTrue(item.hasNonNull("deadLetteredAt"));
            assertFalse(records.find(new Document("_id", id)).first().containsKey("pendingDlt"));
        } finally {
            records.deleteOne(new Document("_id", id));
        }
    }

    @Test
    void pagesQuarantinedProjectionsWithoutReadingPayloads(@Autowired MongoTemplate mongo,
            @Autowired ObjectMapper mapper) throws Exception {
        for (var bad : List.of("offset=-1&limit=1", "offset=0&limit=-1", "offset=0&limit=101",
                "offset=0&limit=1&productId=0")) {
            assertEquals(400, list(bad).statusCode());
        }
        var records = mongo.getCollection("projection_inbox");
        for (int i = 1; i <= 3; i++) {
            records.insertOne(new Document("_id", "tp-query:1:" + i)
                    .append("productKey", Integer.toString(400 + i)).append("message", "private")
                    .append("deadLetteredAt", new java.util.Date(1000)).append("attempts", 5));
        }
        try {
            var response = list("offset=1&limit=1");
            assertEquals(200, response.statusCode());
            var page = mapper.readTree(response.body());
            assertEquals(3, page.get("totalElements").asInt());
            assertEquals(1, page.get("content").size());
            var item = page.get("content").get(0);
            assertEquals("tp-query:1:2", item.get("sourceId").asString());
            assertEquals(0, item.get("replayVersion").asInt());
            assertFalse(item.has("message"));
            var count = mapper.readTree(list("offset=0&limit=0&productId=401").body());
            assertEquals(1, count.get("totalElements").asInt());
            assertEquals(0, count.get("content").size());
        } finally {
            records.deleteMany(new Document("productKey", new Document("$in", List.of("401", "402", "403"))));
        }
    }

    @Test
    void releasesOnlyMatchingVersionsAndProcessesByOffsetAfterBatch(@Autowired MongoTemplate mongo) throws Exception {
        var records = mongo.getCollection("projection_inbox");
        var product = new Document("productKey", "177");
        var first = """
                {"eventId":601,"eventType":"PRODUCT_CREATED","payload":{"id":177,"name":"First",
                "description":"Product","imageUrl":"image","value":10.50}}
                """;
        var second = first.replace("CREATED", "UPDATED").replace("601", "602").replace("First", "Second");
        for (int i = 1; i <= 3; i++) {
            var record = new Document(product).append("_id", "tp-query:2:" + (600 + i))
                    .append("offset", 600L + i).append("message", i == 1 ? first : second)
                    .append("attempts", 3).append("deadLetteredAt", new java.util.Date());
            if (i == 3) {
                record.append("replayVersion", 1L);
            }
            records.insertOne(record);
        }
        var body = """
                [{"stage":"projection","sourceId":"tp-query:2:602","productKey":"177","replayVersion":0},
                 {"stage":"projection","sourceId":"tp-query:2:601","productKey":"177","replayVersion":0},
                 {"stage":"projection","sourceId":"tp-query:2:603","productKey":"177","replayVersion":0}]
                """;
        try (var client = HttpClient.newHttpClient()) {
            var url = URI.create("http://localhost:" + port + "/internal/quarantine/reprocess/batch");
            var req = HttpRequest.newBuilder(url).header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(body));
            var read = HttpResponse.BodyHandlers.ofString();
            var authorized = req.build();
            var response = client.send(authorized, read);
            assertEquals(200, response.statusCode());
            assertEquals("2", response.body());
            assertEquals("0", client.send(authorized, read).body());
            assertEquals(400, client.send(req.POST(HttpRequest.BodyPublishers.ofString("[]")).build(), read).statusCode());
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                assertEquals("Second", reads.findById(177).orElseThrow().name());
                assertEquals(1, records.countDocuments(product));
            });
            assertEquals("tp-query:2:603", records.find(product).first().getString("_id"));
        } finally {
            records.deleteMany(product);
        }
    }

    @Test
    void selectsUnclaimedVersionsByCursorAndRejectsInvalidScopes(@Autowired MongoTemplate mongo,
            @Autowired ObjectMapper mapper) throws Exception {
        var records = mongo.getCollection("projection_inbox");
        var product = new Document("productKey", "178");
        for (int i = 1; i <= 3; i++) {
            var record = new Document(product).append("_id", "tp-query:3:" + i)
                    .append("offset", (long) i).append("message", "private").append("replayVersion", 7L)
                    .append("deadLetteredAt", new java.util.Date());
            if (i == 2) {
                record.append("claim", "reserved");
            }
            records.insertOne(record);
        }
        try (var client = HttpClient.newHttpClient()) {
            var url = "http://localhost:" + port + "/internal/quarantine/reprocess/candidates";
            var builder = HttpRequest.newBuilder(URI.create(url));
            var read = HttpResponse.BodyHandlers.ofString();
            for (var params : List.of("?productId=-1", "?before=bad")) {
                assertEquals(400, client.send(builder.uri(URI.create(url + params)).build(), read).statusCode());
            }
            var request = builder.uri(URI.create(url + "?productId=178&before=tp-query:3:3")).build();
            var response = client.send(request, read);
            assertEquals(200, response.statusCode());
            var versions = mapper.readTree(response.body());
            assertEquals(1, versions.size());
            assertEquals("tp-query:3:1", versions.get(0).path("sourceId").asString());
            assertEquals(7, versions.get(0).path("replayVersion").asInt());
            assertFalse(response.body().contains("private"));
            var all = client.send(builder.uri(URI.create(url)).build(), read);
            assertTrue(mapper.readTree(all.body()).size() >= 2);
        } finally {
            records.deleteMany(product);
        }
    }

    private HttpResponse<String> list(String params) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/internal/quarantine?" + params))
                .GET().build();
        try (var client = HttpClient.newHttpClient()) {
            return client.send(request, HttpResponse.BodyHandlers.ofString());
        }
    }

    private HttpRequest correction(String body) {
        return HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/internal/quarantine/payload"))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString(body)).build();
    }

    private HttpRequest request(String body) {
        return HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/internal/quarantine/reprocess"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body)).build();
    }

    @Test
    void derivesProductKeyForLegacyMessages(@Autowired KafkaTemplate<String, String> kafka) {
        kafka.send("tp-query", """
                {"eventType":"PRODUCT_CREATED","payload":{"id":83,"name":"Legacy",
                "description":"Description","value":8,"imageUrl":"image"}}
                """).join();
        kafka.send("tp-query", """
                {"eventType":"REVIEW_CREATED","payload":{"productId":83,"id":6,"userName":"User","rating":4}}
                """).join();
        await().atMost(Duration.ofSeconds(10))
                .until(() -> reads.findById(83).map(p -> p.reviews().size() == 1).orElse(false));
    }

    @Test
    void transientFailureRecoversBeforeFollowingEvent(@Autowired KafkaTemplate<String, String> kafka,
            @Autowired MongoTemplate mongo) {
        kafka.send("tp-query", "72", """
                {"eventId":71,"eventType":"REVIEW_CREATED","payload":{"productId":72,"id":5,
                "userName":"User","rating":3}}
                """).join();
        var pending = Query.query(Criteria.where("productKey").is("72").and("attempts").gte(1));
        await().pollInterval(Duration.ofMillis(10)).atMost(Duration.ofSeconds(10))
                .until(() -> mongo.findOne(pending, Document.class, "projection_inbox") != null);
        projection.create(70L, new ProductEventPayload(72, "Repaired", "Description", BigDecimal.ONE, "image"));
        await().atMost(Duration.ofSeconds(10)).until(() -> reads.findById(72).orElseThrow().reviews().size() == 1);
    }

    @Test
    void legacyReplaysRespectDeletionAndDoNotDuplicateReviews() {
        var product = new ProductEventPayload(21, "Legacy", "Description", BigDecimal.ONE, "image");
        var review = new ReviewEventPayload(15, "User", 3, 21);
        projection.create(null, product);
        projection.addReview(null, review);
        projection.addReview(null, review);
        assertEquals(List.of(new Review("15", "User", 3)), reads.findById(21).orElseThrow().reviews());
        projection.delete(null, 21);
        projection.create(null, product);
        assertTrue(reads.findById(21).isEmpty());
    }

    @Test
    void rejectsOutOfRangeReviewBeforeProjection() {
        for (int score : List.of(-1, 6)) {
            var invalid = new ReviewEventPayload(19, "User", score, 21);
            assertThrows(IllegalArgumentException.class, () -> projection.addReview(20L, invalid));
        }
    }

    @Test
    void deletingMissingProductPreventsLateCreation() {
        projection.delete(7L, 17);
        projection.create(6L, new ProductEventPayload(17, "First", "Description", BigDecimal.ONE, "image"));
        assertTrue(reads.findById(17).isEmpty());
    }

    @Test
    void replaysDoNotOverwriteNewerDataDuplicateReviewsOrResurrectProducts() {
        var created = new ProductEventPayload(42, "First", "Description", BigDecimal.ONE, "image");
        var updated = new ProductEventPayload(42, "Updated", "Description", new BigDecimal("12.34"), "image");
        var review = new ReviewEventPayload(7, "User", 5, 42);
        assertThrows(IllegalStateException.class, () -> projection.addReview(2L, review));

        projection.create(1L, created);
        projection.addReview(2L, review);
        projection.addReview(2L, review);
        projection.update(3L, updated);
        projection.create(1L, created);
        projection.update(2L, created);
        projection.update(null, created);
        projection.addReview(4L, new ReviewEventPayload(8, "Other", 0, 42));

        var product = reads.findById(42).orElseThrow();
        assertEquals("Updated", product.name());
        assertEquals(updated.value(), product.value());
        assertEquals(List.of(new Review("7", "User", 5), new Review("8", "Other", 0)), product.reviews());
        assertTrue(reads.findByNameContaining("DATE").contains(product));
        assertTrue(reads.findByNameContaining(".*").isEmpty());

        projection.delete(5L, 42);
        projection.delete(5L, 42);
        projection.create(1L, created);
        projection.addReview(2L, review);
        assertTrue(reads.findAll().stream().noneMatch(p -> p.id() == 42));
        assertTrue(reads.findById(42).isEmpty());
        assertTrue(reads.findByNameContaining("").stream().noneMatch(p -> p.id() == 42));
    }
}
