package com.pixwallet.payments.transfer;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Resolves PIX keys and accounts through the accounts service. */
@Component
public class AccountsClient {

    public sealed interface Resolution {
        record Found(UUID accountId) implements Resolution {}
        /** One of accounts' documented key answers (see KEY_ERRORS): definitive, safe to store and replay. */
        record Rejected(int status, JsonNode body) implements Resolution {}
    }

    /** Network failure, timeout, 5xx or an unrecognised 4xx: nothing is known, so the request must stay retryable. */
    public static class AccountsUnavailableException extends RuntimeException {
        AccountsUnavailableException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    /** The only 4xx answers that are a verdict on the key itself. */
    private static final Map<Integer, String> KEY_ERRORS =
            Map.of(404, "PIX_KEY_NOT_FOUND", 422, "AMBIGUOUS_KEY", 400, "INVALID_KEY");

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
                String expected = KEY_ERRORS.get(status);
                if (expected != null) {
                    JsonNode body;
                    try {
                        body = mapper.readTree(res.getBody());
                    } catch (JacksonException e) {
                        body = null;
                    }
                    if (body != null && expected.equals(body.path("code").asString(null))) {
                        return new Resolution.Rejected(status, body);
                    }
                }
                // anything else (route 404, 401/403, 405, 408, 429, 5xx) says nothing about the key: stay retryable
                throw new AccountsUnavailableException("accounts answered " + status, null);
            });
        } catch (RestClientException | JacksonException | IllegalArgumentException e) {
            throw new AccountsUnavailableException("accounts unreachable: " + e.getClass().getSimpleName(), e);
        }
    }

    public record AccountInfo(UUID accountId, String holderName, String type) {}

    /** Present/empty only on a definitive answer (200, or 404 ACCOUNT_NOT_FOUND); anything else stays retryable. */
    public Optional<AccountInfo> findAccount(UUID accountId) {
        try {
            return rest.get().uri("/accounts/{id}", accountId).exchange((req, res) -> {
                int status = res.getStatusCode().value();
                if (status == 200) {
                    // parse to prove it is an account body, not some proxy's 200
                    JsonNode body = mapper.readTree(res.getBody());
                    String type = body.path("type").asString(null);
                    if (!"PERSON".equals(type) && !"MERCHANT".equals(type)) {
                        throw new AccountsUnavailableException("accounts answered an unknown account type", null);
                    }
                    return Optional.of(new AccountInfo(UUID.fromString(body.path("accountId").asString()),
                            body.path("holderName").asString(null), type));
                }
                if (status == 404) {
                    JsonNode body;
                    try {
                        body = mapper.readTree(res.getBody());
                    } catch (JacksonException e) {
                        body = null;
                    }
                    if (body != null && "ACCOUNT_NOT_FOUND".equals(body.path("code").asString(null))) {
                        return Optional.<AccountInfo>empty();
                    }
                }
                throw new AccountsUnavailableException("accounts answered " + status, null);
            });
        } catch (RestClientException | JacksonException | IllegalArgumentException e) {
            throw new AccountsUnavailableException("accounts unreachable: " + e.getClass().getSimpleName(), e);
        }
    }
}
