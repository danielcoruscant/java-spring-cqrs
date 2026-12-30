package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.http;

import java.time.Duration;
import java.util.Optional;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

import com.labcqrs.javaspringcqrs.command.application.port.out.ReplayProjection;
import com.labcqrs.javaspringcqrs.common.delivery.QuarantineSlice;
import com.labcqrs.javaspringcqrs.common.delivery.ReplayRequest;

/** Acessa a quarentena no serviço de leitura pela API interna. */
@Component
public class ProjectionReplayClient implements ReplayProjection {
    private final RestClient client;

    /** Configura o token Bearer e limita o tempo de conexão e de leitura. */
    public ProjectionReplayClient(@Value("${delivery.replay.query-url}") String queryUrl,
            @Value("${delivery.replay.token}") String token) {
        var factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(Duration.ofSeconds(2));
        factory.setReadTimeout(Duration.ofSeconds(5));
        client = RestClient.builder().baseUrl(queryUrl).requestFactory(factory)
                .defaultHeaders(headers -> headers.setBearerAuth(token)).build();
    }

    /** Busca a faixa solicitada da quarentena e trata a ausência de resposta como falha. */
    public QuarantineSlice fetch(Integer productId, int offset, int limit) {
        var slice = client.get().uri(uri -> uri.path("/internal/dlt")
                .queryParam("offset", offset).queryParam("limit", limit)
                .queryParamIfPresent("productId", Optional.ofNullable(productId)).build())
                .retrieve().body(QuarantineSlice.class);
        if (slice == null) {
            throw new RestClientException("Missing projection quarantine response");
        }
        return slice;
    }

    /** Interpreta HTTP 202 como reagendamento e 204 como ausência de mudança. Outros resultados geram erro. */
    @Override
    public boolean requeue(String sourceId, String productKey, long version) {
        var request = new ReplayRequest("projection", sourceId, productKey, version);
        var status = client.post().uri("/internal/dlt/reprocess")
                .contentType(MediaType.APPLICATION_JSON).body(request)
                .retrieve().toBodilessEntity().getStatusCode();
        if (status.equals(HttpStatus.ACCEPTED)) {
            return true;
        }
        if (status.equals(HttpStatus.NO_CONTENT)) {
            return false;
        }
        throw new RestClientException("Unexpected projection replay response: " + status);
    }
}
