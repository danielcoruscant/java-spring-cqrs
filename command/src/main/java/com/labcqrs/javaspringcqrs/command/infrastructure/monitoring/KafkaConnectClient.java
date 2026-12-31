package com.labcqrs.javaspringcqrs.command.infrastructure.monitoring;

import java.time.Duration;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.MediaType;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

import tools.jackson.databind.JsonNode;

/** Operações do Connect usadas pelo monitor e pela recuperação da outbox. */
@Component
@ConditionalOnProperty(name = "outbox.publisher.strategy", havingValue = "cdc")
class KafkaConnectClient {
    static final String CONNECTOR = "cqrs-outbox";
    private final RestClient connect;

    KafkaConnectClient(@Value("${outbox.cdc.monitor.connect-url}") String url) {
        connect = http().baseUrl(url + "/connectors/" + CONNECTOR).build();
    }

    static RestClient.Builder http() {
        var factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(Duration.ofSeconds(2));
        factory.setReadTimeout(Duration.ofSeconds(3));
        return RestClient.builder().requestFactory(factory);
    }

    JsonNode status() {
        return read("/status");
    }

    JsonNode offset() {
        return read("/offsets").path("offsets").path(0).path("offset");
    }

    private JsonNode read(String path) {
        var body = connect.get().uri(path).retrieve().body(JsonNode.class);
        if (body == null) {
            throw new RestClientException("Empty Kafka Connect response");
        }
        return body;
    }

    /** O Connect reavalia o filtro ao receber o pedido. Aceite não confirma recuperação. */
    void restartFailed() {
        var response = connect.post().uri("/restart?includeTasks=true&onlyFailed=true")
                .contentType(MediaType.APPLICATION_JSON).retrieve().toBodilessEntity();
        if (!response.getStatusCode().is2xxSuccessful()) {
            throw new RestClientException("Kafka Connect rejected restart");
        }
    }
}
