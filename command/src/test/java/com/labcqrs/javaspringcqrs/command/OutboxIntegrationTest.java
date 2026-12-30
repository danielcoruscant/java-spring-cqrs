package com.labcqrs.javaspringcqrs.command;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.never;

import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import com.labcqrs.javaspringcqrs.command.application.port.in.CommandBus;
import com.labcqrs.javaspringcqrs.command.application.port.in.command.CreateProduct;
import com.labcqrs.javaspringcqrs.command.application.port.in.command.CreateReview;
import com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox.OutboxPublisher;
import com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox.OutboxQuarantine;
import com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox.OutboxReplay;
import com.labcqrs.javaspringcqrs.common.delivery.PayloadCorrection;

import jakarta.persistence.EntityManager;
import tools.jackson.databind.ObjectMapper;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "outbox.scheduling.enabled=false", "outbox.batch-size=1",
        "delivery.retry.max-dlt-attempts=2", "delivery.retry.initial-delay-ms=30000" })
@EmbeddedKafka(partitions = 1, topics = "tp-query", bootstrapServersProperty = "spring.kafka.bootstrap-servers")
@Testcontainers(disabledWithoutDocker = true)
class OutboxIntegrationTest {
    @Autowired CommandBus commands;
    @Autowired JdbcTemplate db;
    @Autowired OutboxPublisher publisher;
    @Autowired EmbeddedKafkaBroker broker;
    @Autowired ObjectMapper mapper;
    @MockitoSpyBean KafkaTemplate<?, ?> kafka;

    // Testcontainers owns the lifecycle of this container through @Container.
    @SuppressWarnings("resource")
    @Container
    static final GenericContainer<?> MYSQL = new GenericContainer<>(
            "mysql@sha256:fc2e8fbc84d4faa389a761fa6033df1b4a40b21b4dc50b69eb5c2a8b0ac8adc3")
            .withCommand("--default-storage-engine=InnoDB", "--transaction-isolation=READ-COMMITTED")
            .withEnv("MYSQL_DATABASE", "command")
            .withEnv("MYSQL_ROOT_PASSWORD", "test")
            .withExposedPorts(3306);

    @DynamicPropertySource
    static void database(DynamicPropertyRegistry properties) {
        properties.add("spring.datasource.url", () -> "jdbc:mysql://" + MYSQL.getHost() + ":"
                + MYSQL.getMappedPort(3306) + "/command?allowPublicKeyRetrieval=true&useSSL=false");
        properties.add("spring.datasource.password", () -> "test");
    }

    @BeforeEach
    void clearDatabase() {
        db.update("delete from product_creation_requests");
        db.update("delete from pending_dlt_events");
        db.update("delete from outbox_events");
        db.update("delete from reviews");
        db.update("delete from products");
    }

    private KafkaConsumer<String, String> newConsumer() {
        var props = KafkaTestUtils.consumerProps(broker, "test", false);
        var consumer = new KafkaConsumer<>(props, new StringDeserializer(), new StringDeserializer());
        var partition = new TopicPartition("tp-query", 0);
        consumer.assign(List.of(partition));
        consumer.seek(partition, consumer.endOffsets(List.of(partition)).get(partition));
        return consumer;
    }

    @ParameterizedTest(name = "one product per key, conflicting data = {0}")
    @ValueSource(booleans = { false, true })
    void concurrentCreationReservesOneKeyAndPublishesOnce(boolean conflict, @LocalServerPort int port)
            throws Exception {
        var uri = URI.create("http://localhost:" + port + "/api/v1/products");
        var start = new CountDownLatch(1);
        try (var client = HttpClient.newHttpClient(); var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var calls = java.util.stream.IntStream.range(0, 8).mapToObj(i -> pool.submit(() -> {
                String name = conflict && i % 2 == 1 ? "B" : "A";
                String body = """
                        {"name":"%s","description":"Description","imageUrl":"image","value":10}
                        """.formatted(name);
                var request = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(15))
                        .header("Content-Type", "application/json").header("Idempotency-Key", "create-1")
                        .POST(HttpRequest.BodyPublishers.ofString(body)).build();
                start.await();
                return client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
            })).toList();
            start.countDown();
            var statuses = new ArrayList<Integer>();
            for (var call : calls) {
                statuses.add(call.get(20, TimeUnit.SECONDS));
            }
            String winner = db.queryForObject("select name from products", String.class);
            for (int i = 0; i < statuses.size(); i++) {
                String requested = conflict && i % 2 == 1 ? "B" : "A";
                assertEquals(winner.equals(requested) ? 201 : 409, statuses.get(i));
            }
        }
        assertEquals(1, db.queryForObject("select count(*) from product_creation_requests", Integer.class));
        assertEquals(1, db.queryForObject("select count(*) from outbox_events", Integer.class));
        try (var consumer = newConsumer()) {
            publisher.publishPending();
            publisher.publishPending();
            var records = KafkaTestUtils.getRecords(consumer, Duration.ofSeconds(10), 1);
            assertEquals(1, records.count());
            var event = mapper.readTree(records.iterator().next().value());
            assertEquals("PRODUCT_CREATED", event.get("eventType").asString());
            assertEquals(db.queryForObject("select id from products", Integer.class),
                    event.get("payload").get("id").asInt());
            assertEquals(0, db.queryForObject("select count(*) from outbox_events", Integer.class));
        }
    }

    @ParameterizedTest(name = "skips locked product, other product available = {0}")
    @ValueSource(booleans = { true, false })
    void concurrentPublisherSkipsLockedHeadAndItsSuccessor(boolean otherProduct) throws Exception {
        commands.execute(new CreateProduct("A", "Description", "image", BigDecimal.TEN));
        int a = db.queryForObject("select id from products", Integer.class);
        commands.execute(new CreateReview(a, "User", 5));
        var ids = db.queryForList("select id from outbox_events order by id", Long.class);
        if (otherProduct) {
            commands.execute(new CreateProduct("B", "Description", "image", BigDecimal.ONE));
        }

        // Pause A1 inside its transaction, before sending to the real broker.
        var locked = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        doAnswer(call -> {
            locked.countDown();
            assertTrue(release.await(20, TimeUnit.SECONDS));
            return call.callRealMethod();
        }).when(kafka).send(eq("tp-query"), argThat(Integer.toString(a)::equals), any());

        try (var consumer = newConsumer(); var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = pool.submit(publisher::publishPending);
            try {
                assertTrue(locked.await(5, TimeUnit.SECONDS));
                // Must finish while A1 is still locked, even when no other product is ready.
                pool.submit(publisher::publishPending).get(10, TimeUnit.SECONDS);
                assertEquals(ids, db.queryForList("select id from outbox_events order by id", Long.class));
            } finally {
                release.countDown();
            }
            first.get(15, TimeUnit.SECONDS);
            assertEquals(List.of(ids.getLast()), db.queryForList("select id from outbox_events", Long.class));
            publisher.publishPending();

            var records = KafkaTestUtils.getRecords(consumer, Duration.ofSeconds(10), otherProduct ? 3 : 2)
                    .records(new TopicPartition("tp-query", 0));
            int start = otherProduct ? 1 : 0;
            assertEquals(start + 2, records.size());
            if (otherProduct) {
                assertEquals(db.queryForObject("select id from products where name = 'B'", String.class),
                        records.getFirst().key());
            }
            for (int i = 0; i < ids.size(); i++) {
                var record = records.get(start + i);
                assertEquals(Integer.toString(a), record.key());
                assertEquals(ids.get(i), mapper.readTree(record.value()).get("eventId").asLong());
            }
            assertEquals(0, db.queryForObject("select count(*) from outbox_events", Integer.class));
        }
    }

    @Test
    void ackBeforeCommitStillBlocksOnlyTheSameProduct(@Autowired TransactionTemplate transactions,
            @Autowired EntityManager entities) throws Exception {
        commands.execute(new CreateProduct("A", "Description", "image", BigDecimal.TEN));
        int a = db.queryForObject("select id from products", Integer.class);
        commands.execute(new CreateReview(a, "User", 5));
        commands.execute(new CreateProduct("B", "Description", "image", BigDecimal.ONE));
        var ids = db.queryForList("select id from outbox_events order by id", Long.class);

        try (var consumer = newConsumer(); var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            transactions.executeWithoutResult(status -> {
                publisher.publishPending();
                // A1 já recebeu ACK e o DELETE foi executado, mas o commit ainda está pendente.
                entities.flush();
                var second = pool.submit(publisher::publishPending);
                assertDoesNotThrow(() -> second.get(10, TimeUnit.SECONDS));
            });
            assertEquals(List.of(ids.get(1)), db.queryForList("select id from outbox_events", Long.class));
            publisher.publishPending();

            var records = KafkaTestUtils.getRecords(consumer, Duration.ofSeconds(10), 3)
                    .records(new TopicPartition("tp-query", 0));
            assertEquals(List.of(ids.getFirst(), ids.getLast(), ids.get(1)), records.stream()
                    .map(record -> mapper.readTree(record.value()).get("eventId").asLong()).toList());
        }
    }

    @Test
    void onlyOneCorrectionWinsAndKeepsThePendingDltHold(@Autowired OutboxReplay replay,
            @Autowired OutboxQuarantine quarantine) throws Exception {
        commands.execute(new CreateProduct("A", "Description", "image", BigDecimal.ONE));
        int product = db.queryForObject("select id from products", Integer.class);
        long source = db.queryForObject("select id from outbox_events", Long.class);
        db.update("update outbox_events set attempts=5, dlt_failures=2");
        publisher.publishPending();
        var start = new CountDownLatch(1);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var calls = java.util.stream.IntStream.range(0, 8).mapToObj(i -> pool.submit(() -> {
                var payload = mapper.readTree("""
                        {"id":%d,"name":"Fixed%d","description":"Description","imageUrl":"image","value":1}
                        """.formatted(product, i));
                start.await();
                return replay.correctPayload(new PayloadCorrection("outbox", Long.toString(source),
                        Integer.toString(product), 0L, payload));
            })).toList();
            start.countDown();
            var winners = new ArrayList<Integer>();
            for (int i = 0; i < calls.size(); i++) {
                if (calls.get(i).get(10, TimeUnit.SECONDS)) {
                    winners.add(i);
                }
            }
            assertEquals(1, winners.size());
            var saved = mapper.readTree(db.queryForObject("select payload from outbox_events", String.class));
            assertEquals("Fixed" + winners.getFirst(), saved.get("name").asString());
        }
        publisher.publishPending();
        var held = quarantine.fetch(product, 0, 10).content().getFirst();
        assertEquals(1L, held.replayVersion());
        assertEquals(2, held.pendingDlt().failures());
        assertFalse(replay.requeue(source, product, 0));
        assertTrue(replay.requeue(source, product, 1));
    }

    @Test
    void concurrentReplayAndCorrectionCannotBothChangeOneVersion(@Autowired OutboxReplay replay) throws Exception {
        commands.execute(new CreateProduct("Original", "Description", "image", BigDecimal.ONE));
        int product = db.queryForObject("select id from products", Integer.class);
        long source = db.queryForObject("select id from outbox_events", Long.class);
        db.update("update outbox_events set attempts=5, dead_lettered_at=current_timestamp");
        var payload = mapper.readTree("""
                {"id":%d,"name":"Fixed","description":"Description","imageUrl":"image","value":1}
                """.formatted(product));
        var edit = new PayloadCorrection("outbox", Long.toString(source), Integer.toString(product), 0L, payload);
        var start = new CountDownLatch(1);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var correction = pool.submit(() -> {
                start.await();
                return replay.correctPayload(edit);
            });
            var release = pool.submit(() -> {
                start.await();
                return replay.requeue(source, product, 0);
            });
            start.countDown();
            boolean corrected = correction.get(10, TimeUnit.SECONDS);
            assertEquals(!corrected, release.get(10, TimeUnit.SECONDS));
            assertEquals(1L, db.queryForObject("select replay_version from outbox_events", Long.class));
            var saved = mapper.readTree(db.queryForObject("select payload from outbox_events", String.class));
            assertEquals(corrected ? "Fixed" : "Original", saved.get("name").asString());
            assertEquals(corrected ? 1 : 0, db.queryForObject(
                    "select count(*) from outbox_events where dead_lettered_at is not null", Integer.class));
        }
    }

    @Test
    void manualHoldRollsBackWithTheOutboxTransaction(@Autowired TransactionTemplate transactions,
            @Autowired OutboxQuarantine quarantine) {
        commands.execute(new CreateProduct("A", "Description", "image", BigDecimal.ONE));
        // A row left by an older deployment already exceeded the new budget.
        db.update("update outbox_events set attempts=5, dlt_failures=6");
        transactions.executeWithoutResult(status -> {
            publisher.publishPending();
            assertEquals(1, quarantine.fetch(null, 0, 10).totalElements());
            status.setRollbackOnly();
        });
        assertEquals(0, db.queryForObject("select count(*) from pending_dlt_events", Integer.class));
        assertEquals(1, db.queryForObject("select count(*) from outbox_events", Integer.class));
        publisher.publishPending();
        assertEquals(6, quarantine.fetch(null, 0, 10).content().getFirst().pendingDlt().failures());
        verify(kafka, never()).send(eq("tp-query.DLT"), any(), any());
    }

    @Test
    void persistsFailedDltAndKeepsSuccessorsBlockedUntilManualReplay(@Autowired OutboxReplay replay,
            @Autowired OutboxQuarantine quarantine) throws Exception {
        commands.execute(new CreateProduct("A", "Description", "image", BigDecimal.ONE));
        int id = db.queryForObject("select id from products", Integer.class);
        long source = db.queryForObject("select id from outbox_events", Long.class);
        db.update("update outbox_events set attempts=5, last_error='original'");
        commands.execute(new CreateReview(id, "User", 5));
        doThrow(new IllegalStateException("offline")).when(kafka).send(eq("tp-query.DLT"), any(), any());
        publisher.publishPending();
        assertEquals(0, quarantine.fetch(id, 0, 20).totalElements());
        db.update("update outbox_events set next_attempt_at=null where id=?", source);
        publisher.publishPending();
        commands.execute(new CreateProduct("B", "Description", "image", BigDecimal.ONE));
        publisher.publishPending();
        publisher.publishPending();
        verify(kafka, times(2)).send(eq("tp-query.DLT"), any(), any());
        assertEquals(List.of(id, id), db.queryForList("select product_id from outbox_events", Integer.class));
        var item = quarantine.fetch(id, 0, 20).content().getFirst();
        assertEquals(2, item.pendingDlt().failures());
        assertEquals("original", item.error());
        assertEquals(source, db.queryForObject("select event_id from pending_dlt_events", Long.class));
        assertSingleReplay(replay, source, id);
        assertEquals(0, db.queryForObject("select count(*) from pending_dlt_events", Integer.class));
        assertEquals(1L, db.queryForObject("select replay_version from outbox_events where id=?", Long.class, source));
        publisher.publishPending();
        publisher.publishPending();
        assertEquals(0, db.queryForObject("select count(*) from outbox_events", Integer.class));
    }

    @Test
    void sendsPersistedEventsWithProductKeyInOrder(@Autowired OutboxReplay replay,
            @Autowired OutboxQuarantine quarantine) throws Exception {
        commands.execute(new CreateProduct("Product", "Description", "image", new BigDecimal("12.34")));
        int id = db.queryForObject("select id from products", Integer.class);
        commands.execute(new CreateReview(id, "User", 5));
        var ids = db.queryForList("select id from outbox_events order by id", Long.class);
        assertEquals(2, ids.size());

        db.update("update outbox_events set dead_lettered_at = current_timestamp where id = ?", ids.getFirst());
        publisher.publishPending();
        assertEquals(ids, db.queryForList("select id from outbox_events order by id", Long.class));
        var listing = quarantine.fetch(id, 0, 20);
        assertEquals(1L, listing.totalElements());
        assertEquals(ids.getFirst().toString(), listing.content().getFirst().sourceId());
        assertSingleReplay(replay, ids.getFirst(), id);

        try (var consumer = newConsumer()) {
            publisher.publishPending();
            assertEquals(List.of(ids.getLast()), db.queryForList("select id from outbox_events", Long.class));
            publisher.publishPending();
            var records = KafkaTestUtils.getRecords(consumer, Duration.ofSeconds(15), 2);
            assertEquals(2, records.count());
            var types = List.of("PRODUCT_CREATED", "REVIEW_CREATED");
            int index = 0;
            for (var record : records) {
                assertEquals(Integer.toString(id), record.key());
                var event = mapper.readTree(record.value());
                assertEquals(ids.get(index), event.get("eventId").asLong());
                assertEquals(types.get(index), event.get("eventType").asString());
                assertTrue(event.get("payload").has("id"));
                index++;
            }
        }
        assertEquals(0, db.queryForObject("select count(*) from outbox_events", Integer.class));
    }

    private void assertSingleReplay(OutboxReplay replay, long source, int productId) throws Exception {
        var start = new CountDownLatch(1);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var calls = java.util.stream.IntStream.range(0, 8).mapToObj(i -> pool.submit(() -> {
                start.await();
                return replay.requeue(source, productId, 0);
            })).toList();
            start.countDown();
            int accepted = 0;
            for (var call : calls) {
                if (call.get(10, TimeUnit.SECONDS)) {
                    accepted++;
                }
            }
            assertEquals(1, accepted);
        }
    }
}
