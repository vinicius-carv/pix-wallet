package com.pixwallet.notifications;

import java.time.Duration;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@Component
public class AccountsClient {

    public record AccountInfo(UUID accountId, String type) {}

    /** Network failure, timeout, 5xx or an unrecognised answer: nothing is known, so the caller may retry. */
    public static class AccountsUnavailableException extends RuntimeException {
        AccountsUnavailableException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    private static final Set<String> TYPES = Set.of("PERSON", "MERCHANT", "SYSTEM");

    private final RestClient rest;
    private final JsonMapper mapper;

    public AccountsClient(@Value("${accounts.base-url}") String baseUrl, JsonMapper mapper) {
        var factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(Duration.ofSeconds(1));
        factory.setReadTimeout(Duration.ofSeconds(2));
        this.rest = RestClient.builder().baseUrl(baseUrl).requestFactory(factory).build();
        this.mapper = mapper;
    }

    /** Empty only on a definitive 404 ACCOUNT_NOT_FOUND; anything unexpected is "unavailable". */
    public Optional<AccountInfo> findAccount(UUID accountId) {
        try {
            return rest.get().uri("/accounts/{id}", accountId).exchange((req, res) -> {
                int status = res.getStatusCode().value();
                JsonNode body = null;
                if (status == 200 || status == 404) {
                    try {
                        body = mapper.readTree(res.getBody());
                    } catch (JacksonException e) {
                        // falls through to "unavailable"
                    }
                }
                if (status == 200 && body != null && TYPES.contains(body.path("type").asString(null))) {
                    return Optional.of(new AccountInfo(accountId, body.path("type").asString()));
                }
                if (status == 404 && body != null && "ACCOUNT_NOT_FOUND".equals(body.path("code").asString(null))) {
                    return Optional.<AccountInfo>empty();
                }
                throw new AccountsUnavailableException("accounts answered " + status, null);
            });
        } catch (RestClientException e) {
            throw new AccountsUnavailableException("accounts unreachable: " + e.getClass().getSimpleName(), e);
        }
    }
}
