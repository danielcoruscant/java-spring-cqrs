package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@SpringBootTest(properties = { "outbox.publisher.strategy=cdc", "outbox.scheduling.enabled=false",
        "outbox.cdc.retention-seconds=3600", "outbox.cdc.batch-size=1" })
@EmbeddedKafka(partitions = 1, topics = "tp-query", bootstrapServersProperty = "spring.kafka.bootstrap-servers",
        brokerProperties = { "transaction.state.log.replication.factor=1", "transaction.state.log.min.isr=1" })
@Testcontainers(disabledWithoutDocker = true)
class CdcRetentionIntegrationTest {
    @SuppressWarnings("resource")
    @Container
    static final GenericContainer<?> MYSQL = new GenericContainer<>(
            "mysql@sha256:fc2e8fbc84d4faa389a761fa6033df1b4a40b21b4dc50b69eb5c2a8b0ac8adc3")
            .withCommand("--transaction-isolation=READ-COMMITTED")
            .withEnv("MYSQL_DATABASE", "command").withEnv("MYSQL_ROOT_PASSWORD", "test").withExposedPorts(3306);

    @DynamicPropertySource
    static void database(DynamicPropertyRegistry properties) {
        properties.add("spring.datasource.url", () -> "jdbc:mysql://" + MYSQL.getHost() + ":"
                + MYSQL.getMappedPort(3306) + "/command?allowPublicKeyRetrieval=true&useSSL=false");
        properties.add("spring.datasource.password", () -> "test");
    }

    @Autowired JdbcTemplate db;
    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired CdcRetention retention;
    @MockitoSpyBean CdcConfirmationListener listener;
    @Autowired TransactionTemplate transactions;

    @BeforeEach
    void clear() {
        db.update("DELETE FROM outbox_cdc");
    }

    private String insert(int id) {
        String message = "{\"eventId\":" + id + ",\"eventType\":\"PRODUCT_UPDATED\",\"payload\":{\"id\":42,\"name\":\"Café\"}}";
        db.update("INSERT INTO outbox_cdc (id,product_id,event_type,payload) VALUES (?,42,'PRODUCT_UPDATED',?)",
                id, message);
        return message;
    }

    private long send(String key, String value) throws Exception {
        return kafka.send("tp-query", key, value).get(10, TimeUnit.SECONDS).getRecordMetadata().offset();
    }

    private List<Long> receipts() {
        return db.queryForList("SELECT event_id FROM outbox_cdc_confirmations ORDER BY event_id", Long.class);
    }

    private List<Long> events() {
        return db.queryForList("SELECT id FROM outbox_cdc ORDER BY id", Long.class);
    }

    @Test
    void databaseFailureRetriesTheSameKafkaRecord() throws Exception {
        doThrow(new TransientDataAccessResourceException("MySQL unavailable"))
                .doCallRealMethod().when(listener).receive(any());
        long offset = send("42", insert(21));
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertEquals(List.of(21L), receipts()));
        verify(listener, times(2)).receive(any());
        assertEquals(offset, db.queryForObject("SELECT kafka_offset FROM outbox_cdc_confirmations", Long.class));
    }

    @Test
    void onlyCommittedExactBytesAuthorizeDeletion(@Autowired EmbeddedKafkaBroker broker) throws Exception {
        var first = insert(1);
        var second = insert(2);
        var third = insert(3);
        try (var producer = new KafkaProducer<String, String>(
                Map.of("bootstrap.servers", broker.getBrokersAsString(), "transactional.id", "aborted-cdc"),
                new StringSerializer(), new StringSerializer())) {
            producer.initTransactions();
            producer.beginTransaction();
            producer.send(new ProducerRecord<>("tp-query", "42", first)).get(10, TimeUnit.SECONDS);
            producer.abortTransaction();
        }
        send("042", first);
        send("42", first.replace("Café", "café"));
        send("42", first + " ");
        long offset = send("42", second);
        send("42", second);
        send("42", third);
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertEquals(List.of(2L, 3L), receipts()));
        assertEquals(offset, db.queryForObject(
                "SELECT kafka_offset FROM outbox_cdc_confirmations WHERE event_id=2", Long.class));
        retention.clean();
        assertEquals(List.of(1L, 2L, 3L), events());

        db.update("UPDATE outbox_cdc_confirmations SET confirmed_at=NOW() - INTERVAL 2 HOUR");
        db.update("UPDATE outbox_cdc SET payload=CONCAT(payload, ' ') WHERE id=2");
        retention.clean();
        assertEquals(List.of(1L, 2L), events());
        assertEquals(List.of(2L), receipts());
        send("42", third);
        send("42", first);
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertEquals(List.of(1L, 2L), receipts()));
    }

    @Test
    void cleanupIsBoundedSkipsLockedRowsAndRollsBackTogether() throws Exception {
        send("42", insert(11));
        send("42", insert(12));
        send("42", insert(13));
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertEquals(List.of(11L, 12L, 13L), receipts()));
        db.update("UPDATE outbox_cdc_confirmations SET confirmed_at=NOW() - INTERVAL 2 HOUR");
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var locked = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var worker = pool.submit(() -> transactions.executeWithoutResult(status -> {
                retention.clean();
                assertEquals(List.of(12L, 13L), events());
                locked.countDown();
                try {
                    release.await(15, TimeUnit.SECONDS);
                } catch (InterruptedException ex) {
                    throw new IllegalStateException(ex);
                }
                status.setRollbackOnly();
            }));
            try {
                assertTrue(locked.await(10, TimeUnit.SECONDS));
                pool.submit(retention::clean).get(5, TimeUnit.SECONDS);
            } finally {
                release.countDown();
            }
            worker.get(10, TimeUnit.SECONDS);
        }
        assertEquals(List.of(11L, 13L), events());
        assertEquals(events(), receipts());
    }
}
