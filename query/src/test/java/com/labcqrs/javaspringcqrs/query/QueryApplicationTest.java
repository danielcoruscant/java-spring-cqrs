package com.labcqrs.javaspringcqrs.query;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.Mockito.when;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.ApplicationContext;
import org.springframework.core.io.ClassPathResource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import com.labcqrs.javaspringcqrs.query.consumer.ProductConsumer;
import com.labcqrs.javaspringcqrs.query.controller.ProductQueryController;
import com.labcqrs.javaspringcqrs.query.repository.ProductRepository;
import com.labcqrs.javaspringcqrs.query.service.ProductQueryService;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "spring.kafka.listener.auto-startup=false",
        "projection.scheduling.enabled=false",
        "spring.mongodb.uri=mongodb://127.0.0.1:1/query?serverSelectionTimeoutMS=1000"})
class QueryApplicationTest {

    @Autowired
    private ApplicationContext context;

    @MockitoBean
    private ProductQueryService service;

    @MockitoBean
    private ProductConsumer consumer;

    @LocalServerPort
    private int port;

    @Test
    void startsWithQueryComponentsAndServesRequests() throws Exception {
        assertNotNull(context.getBean(ProductQueryController.class));
        assertNotNull(context.getBean(ProductRepository.class));
        assertFalse(context.containsBean("productCommandController"));
        when(service.getAllProducts()).thenReturn(List.of());
        var request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/api/v1/products/query"))
                .GET().build();
        try (var client = HttpClient.newHttpClient()) {
            var response = client.send(request, HttpResponse.BodyHandlers.ofString());
            assertEquals(200, response.statusCode());
            assertEquals("[]", response.body());
        }
    }

    @Test
    void hasQueryConfigurationOnly() throws Exception {
        var properties = new YamlPropertySourceLoader().load("application",
                new ClassPathResource("application.yaml")).getFirst();
        assertEquals(8082, properties.getProperty("server.port"));
        assertEquals("mongodb://root:example@localhost:27017/query?authSource=admin",
                properties.getProperty("spring.mongodb.uri"));
        assertFalse(properties.containsProperty("spring.datasource.url"));
    }
}
