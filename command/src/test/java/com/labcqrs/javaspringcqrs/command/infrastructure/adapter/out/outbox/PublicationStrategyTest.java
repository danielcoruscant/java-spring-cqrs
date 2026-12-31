package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.outbox;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import com.labcqrs.javaspringcqrs.command.application.exception.PublicationPendingException;
import com.labcqrs.javaspringcqrs.command.application.port.in.CommandBus;
import com.labcqrs.javaspringcqrs.command.application.port.in.command.CreateProduct;
import com.labcqrs.javaspringcqrs.command.application.port.in.command.CreateReview;
import com.labcqrs.javaspringcqrs.command.application.port.in.command.DeleteProduct;
import com.labcqrs.javaspringcqrs.command.application.port.in.command.UpdateProduct;

import jakarta.persistence.EntityManager;
import tools.jackson.databind.ObjectMapper;

@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:h2:mem:cdc;MODE=MySQL;NON_KEYWORDS=VALUE",
        "spring.datasource.username=sa", "spring.datasource.password=",
        "spring.jpa.hibernate.ddl-auto=create-drop", "outbox.publisher.strategy=cdc",
        "spring.kafka.listener.auto-startup=false", "outbox.scheduling.enabled=false"
})
class PublicationStrategyTest {
    @Autowired ApplicationContext context;
    @Autowired JdbcTemplate db;
    @Autowired ObjectMapper mapper;
    @Autowired EntityManager entities;
    @Autowired CommandBus commands;
    @Autowired PublicationStrategy cdc;
    private final CreateProduct create = new CreateProduct("A", "Description", "image", BigDecimal.TEN, "key");

    @BeforeEach
    void clear() {
        for (String table : List.of("outbox_cdc", "outbox_events", "product_creation_requests",
                "reviews", "products")) {
            db.update("delete from " + table);
        }
    }

    @Test
    void writesOnlyCdcRowsWithThePollingContractAndOneIdPerCommand() {
        assertTrue(context.getBeansOfType(OutboxPublisher.class).isEmpty());
        assertFalse(context.containsBean("outboxScheduling"));
        commands.execute(create);
        commands.execute(create);
        int id = db.queryForObject("select id from products", Integer.class);
        commands.execute(new UpdateProduct(id, "Updated", "Description", "image", BigDecimal.TEN));
        commands.execute(new CreateReview(id, "User", 5));
        commands.execute(new DeleteProduct(id));

        assertEquals(0, db.queryForObject("select count(*) from outbox_events", Integer.class));
        var types = List.of("PRODUCT_CREATED", "PRODUCT_UPDATED", "REVIEW_CREATED", "PRODUCT_DELETED");
        var rows = db.queryForList("select id, product_id, cast(payload as varchar) as payload from outbox_cdc order by id");
        assertEquals(types.size(), rows.size());
        for (int i = 0; i < rows.size(); i++) {
            var row = rows.get(i);
            var event = mapper.readTree(row.get("payload").toString());
            assertEquals(row.get("id"), event.get("eventId").asLong());
            assertEquals(id, row.get("product_id"));
            assertEquals(types.get(i), event.get("eventType").asString());
            var payload = event.get("payload");
            assertEquals(id, switch (i) {
                case 2 -> payload.get("productId").asInt();
                case 3 -> payload.asInt();
                default -> payload.get("id").asInt();
            });
        }
    }

    @Test
    void rollbackIncludesKeyAndBothOutboxes(@Autowired TransactionTemplate transactions) {
        transactions.executeWithoutResult(tx -> {
            commands.execute(create);
            entities.flush();
            assertEquals(1, db.queryForObject("select count(*) from outbox_cdc", Integer.class));
            tx.setRollbackOnly();
        });
        for (String table : List.of("outbox_cdc", "outbox_events", "products", "product_creation_requests")) {
            assertEquals(0, db.queryForObject("select count(*) from " + table, Integer.class));
        }
        commands.execute(create);
        assertEquals(1, db.queryForObject("select count(*) from outbox_cdc", Integer.class));
    }

    @Test
    void refusesInvalidModeAndSwitchesWithOutstandingRecords() {
        assertThrows(IllegalArgumentException.class, () -> new PublicationStrategy("poling", entities, mapper));
        var polling = new PublicationStrategy("polling", entities, mapper);
        polling.requireDrainedOutbox();
        commands.execute(create);
        assertThrows(IllegalStateException.class, polling::requireDrainedOutbox);
        int id = db.queryForObject("select id from products", Integer.class);
        db.update("""
                insert into outbox_events(product_id,event_type,payload,dead_lettered_at)
                values (?, 'PRODUCT_UPDATED', '{}', current_timestamp)
                """, id);
        assertThrows(IllegalStateException.class, cdc::requireDrainedOutbox);
        assertThrows(PublicationPendingException.class, () -> commands.execute(
                new UpdateProduct(id, "B", "Description", "image", BigDecimal.ONE)));
        assertEquals("A", db.queryForObject("select name from products", String.class));
        assertEquals(1, db.queryForObject("select count(*) from outbox_cdc", Integer.class));
    }
}
