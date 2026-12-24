package com.labcqrs.javaspringcqrs.command;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.ApplicationContext;
import org.springframework.core.io.ClassPathResource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import com.labcqrs.javaspringcqrs.command.bus.CommandBus;
import com.labcqrs.javaspringcqrs.command.controller.ProductCommandController;
import com.labcqrs.javaspringcqrs.command.domain.dto.CreateProductCommand;
import com.labcqrs.javaspringcqrs.command.repository.ProductRepository;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "spring.datasource.url=jdbc:h2:mem:command-test;DB_CLOSE_DELAY=-1",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.jpa.hibernate.ddl-auto=create-drop"
})
class CommandApplicationTest {

    @Autowired
    private ApplicationContext context;

    @MockitoBean
    private CommandBus commandBus;

    @LocalServerPort
    private int port;

    @Test
    void startsWithCommandComponentsAndRejectsInvalidRequest() throws Exception {
        assertNotNull(context.getBean(ProductCommandController.class));
        assertNotNull(context.getBean(ProductRepository.class));
        assertFalse(context.containsBean("queryProductRepository"));
        var request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/api/v1/products"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{}"))
                .build();
        try (var client = HttpClient.newHttpClient()) {
            assertEquals(400, client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode());
        }
    }

    @Test
    void acceptsValidCommand() throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/api/v1/products"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(
                        "{\"name\":\"Product\",\"description\":\"Description\",\"imageUrl\":\"image\",\"value\":10}"))
                .build();
        try (var client = HttpClient.newHttpClient()) {
            assertEquals(201, client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode());
        }
        verify(commandBus).execute(any(CreateProductCommand.class));
    }

    @Test
    void hasCommandConfigurationOnly() throws Exception {
        var properties = new YamlPropertySourceLoader().load("application",
                new ClassPathResource("application.yaml")).getFirst();
        assertEquals(8080, properties.getProperty("server.port"));
        assertEquals("jdbc:mysql://localhost:3306/command", properties.getProperty("spring.datasource.url"));
        assertFalse(properties.containsProperty("spring.mongodb.uri"));
    }
}
