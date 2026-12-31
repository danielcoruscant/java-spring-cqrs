package com.labcqrs.javaspringcqrs.command.infrastructure.adapter.out.http;

import java.time.Duration;
import java.util.List;
import java.util.Optional;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

import com.labcqrs.javaspringcqrs.command.application.exception.PayloadCorrectionException;
import com.labcqrs.javaspringcqrs.command.application.exception.QuarantineUnavailableException;
import com.labcqrs.javaspringcqrs.command.application.exception.ReplayUnavailableException;
import com.labcqrs.javaspringcqrs.command.application.port.out.QuarantineSource;
import com.labcqrs.javaspringcqrs.command.application.port.out.ReplayProjection;
import com.labcqrs.javaspringcqrs.common.delivery.InvalidPayloadCorrectionException;
import com.labcqrs.javaspringcqrs.common.delivery.PayloadCorrection;
import com.labcqrs.javaspringcqrs.common.delivery.QuarantineSlice;
import com.labcqrs.javaspringcqrs.common.delivery.ReplayRequest;

/** Acessa a quarentena no serviço de leitura pela API interna. */
@Component
public class ProjectionReplayClient implements QuarantineSource, ReplayProjection {
    private final RestClient client;

    /** Configura o endereço interno e limita o tempo de conexão e de leitura. */
    public ProjectionReplayClient(@Value("${delivery.replay.query-url}") String queryUrl) {
        var factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(Duration.ofSeconds(2));
        factory.setReadTimeout(Duration.ofSeconds(5));
        client = RestClient.builder().baseUrl(queryUrl).requestFactory(factory).build();
    }

    /** Busca a faixa solicitada da quarentena e trata a ausência de resposta como falha. */
    @Override
    public QuarantineSlice fetch(Integer productId, int offset, int limit) {
        try {
            var slice = client.get().uri(uri -> uri.path("/internal/quarantine")
                    .queryParam("offset", offset).queryParam("limit", limit)
                    .queryParamIfPresent("productId", Optional.ofNullable(productId)).build())
                    .retrieve().body(QuarantineSlice.class);
            if (slice == null) {
                throw new RestClientException("Missing projection quarantine response");
            }
            return slice;
        } catch (RestClientException ex) {
            throw new QuarantineUnavailableException(ex);
        }
    }

    @Override
    public boolean correctPayload(PayloadCorrection request) {
        try {
            var status = client.put().uri("/internal/quarantine/payload")
                    .contentType(MediaType.APPLICATION_JSON).body(request)
                    .retrieve().toBodilessEntity().getStatusCode();
            if (!status.equals(HttpStatus.NO_CONTENT)) {
                throw new RestClientException("Unexpected projection correction response: " + status);
            }
            return true;
        } catch (HttpClientErrorException.Conflict conflict) {
            return false;
        } catch (HttpClientErrorException.BadRequest invalid) {
            throw new InvalidPayloadCorrectionException("Invalid projection correction", invalid);
        } catch (RestClientException ex) {
            throw new PayloadCorrectionException(ex);
        }
    }

    /** Interpreta HTTP 202 como reagendamento e 204 como ausência de mudança. Outros resultados geram erro. */
    @Override
    public boolean requeue(String sourceId, String productKey, long version) {
        var request = new ReplayRequest("projection", sourceId, productKey, version);
        try {
            var status = client.post().uri("/internal/quarantine/reprocess")
                    .contentType(MediaType.APPLICATION_JSON).body(request)
                    .retrieve().toBodilessEntity().getStatusCode();
            if (status.equals(HttpStatus.ACCEPTED)) {
                return true;
            }
            if (status.equals(HttpStatus.NO_CONTENT)) {
                return false;
            }
            throw new RestClientException("Unexpected projection replay response: " + status);
        } catch (RestClientException ex) {
            throw new ReplayUnavailableException(ex);
        }
    }

    @Override
    public List<ReplayRequest> candidates(Integer productId, String before) {
        try {
            var items = client.get().uri(uri -> uri.path("/internal/quarantine/reprocess/candidates")
                    .queryParamIfPresent("productId", Optional.ofNullable(productId))
                    .queryParamIfPresent("before", Optional.ofNullable(before)).build())
                    .retrieve().body(ReplayRequest[].class);
            if (items == null || items.length > QuarantineSlice.MAX_SIZE) {
                throw new RestClientException("Invalid projection batch selection");
            }
            for (var item : items) {
                if (item == null || !"projection".equals(item.stage())
                        || productId != null && !productId.toString().equals(item.productKey())
                        || before != null && item.sourceId().compareTo(before) >= 0) {
                    throw new RestClientException("Unexpected projection identity");
                }
            }
            return List.of(items);
        } catch (RestClientException ex) {
            throw new QuarantineUnavailableException(ex);
        }
    }

    @Override
    public int requeueBatch(List<ReplayRequest> selection) {
        try {
            var response = client.post().uri("/internal/quarantine/reprocess/batch")
                    .contentType(MediaType.APPLICATION_JSON).body(selection)
                    .retrieve().toEntity(Integer.class);
            Integer count = response.getBody();
            if (!response.getStatusCode().equals(HttpStatus.OK) || count == null || count < 0 || count > selection.size()) {
                throw new RestClientException("Invalid projection batch response");
            }
            return count;
        } catch (RestClientException ex) {
            throw new ReplayUnavailableException(ex);
        }
    }
}
