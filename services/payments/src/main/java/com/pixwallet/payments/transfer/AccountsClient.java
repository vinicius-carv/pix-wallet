package com.pixwallet.payments.transfer;

import java.time.Duration;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Resolves PIX keys through the accounts service. */
@Component
public class AccountsClient {

    public sealed interface Resolution {
        record Found(UUID accountId) implements Resolution {}
        /** A definitive 4xx from accounts (unknown, ambiguous or invalid key): safe to store and replay. */
        record Rejected(int status, JsonNode body) implements Resolution {}
    }

    /** Network failure, timeout or 5xx: nothing is known, so the request must stay retryable. */
    public static class AccountsUnavailableException extends RuntimeException {
        AccountsUnavailableException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    private final RestClient rest;
    private final JsonMapper mapper;

    public AccountsClient(@Value("${accounts.base-url}") String baseUrl, JsonMapper mapper) {
        var factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(Duration.ofSeconds(1));
        factory.setReadTimeout(Duration.ofSeconds(2));
        this.rest = RestClient.builder().baseUrl(baseUrl).requestFactory(factory).build();
        this.mapper = mapper;
    }

    public Resolution resolve(String pixKey) {
        try {
            return rest.get().uri("/pix-keys/{value}", pixKey).exchange((req, res) -> {
                int status = res.getStatusCode().value();
                if (status == 200) {
                    String id = mapper.readTree(res.getBody()).path("accountId").asString();
                    return new Resolution.Found(UUID.fromString(id));
                }
                if (status >= 400 && status < 500) {
                    JsonNode body;
                    try {
                        body = mapper.readTree(res.getBody());
                    } catch (JacksonException e) {
                        body = null;
                    }
                    if (body == null || !body.hasNonNull("code")) {
                        body = mapper.createObjectNode().put("code", status == 404 ? "PIX_KEY_NOT_FOUND" : "INVALID_KEY")
                                .put("message", "PIX key could not be resolved");
                    }
                    return new Resolution.Rejected(status, body);
                }
                throw new AccountsUnavailableException("accounts answered " + status, null);
            });
        } catch (RestClientException | JacksonException | IllegalArgumentException e) {
            throw new AccountsUnavailableException("accounts unreachable: " + e.getClass().getSimpleName(), e);
        }
    }
}
