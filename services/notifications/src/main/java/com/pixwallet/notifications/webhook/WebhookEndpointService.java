package com.pixwallet.notifications.webhook;

import com.pixwallet.notifications.AccountsClient;
import com.pixwallet.notifications.ApiException;
import com.pixwallet.notifications.Mask;
import java.security.SecureRandom;
import java.time.Instant;
import java.util.Base64;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

@Service
public class WebhookEndpointService {

    private static final Logger log = LoggerFactory.getLogger(WebhookEndpointService.class);

    /** What delivery needs. */
    public record Endpoint(String url, String secret) {}

    public record EndpointView(String url, Instant updatedAt) {}

    public record PutResult(String url, String secret, Instant updatedAt) {}

    private final JdbcClient jdbc;
    private final AccountsClient accounts;
    private final WebhookUrlValidator validator;
    private final SecureRandom random = new SecureRandom();

    WebhookEndpointService(JdbcClient jdbc, AccountsClient accounts, WebhookUrlValidator validator) {
        this.jdbc = jdbc;
        this.accounts = accounts;
        this.validator = validator;
    }

    /** A new secret on every call; it is returned here and never again. */
    PutResult put(UUID merchant, String url) {
        if (!validator.isValid(url)) {
            throw new ApiException(HttpStatus.BAD_REQUEST, "INVALID_WEBHOOK_URL", "Invalid webhook URL");
        }
        var account = accounts.findAccount(merchant)
                .orElseThrow(() -> new ApiException(HttpStatus.NOT_FOUND, "ACCOUNT_NOT_FOUND", "Account not found"));
        if (!"MERCHANT".equals(account.type())) {
            throw new ApiException(HttpStatus.UNPROCESSABLE_ENTITY, "NOT_A_MERCHANT", "Account is not a merchant");
        }
        byte[] raw = new byte[32];
        random.nextBytes(raw);
        // shortcut: secret stored in plaintext in the notifications DB, move to AWS Secrets Manager/KMS envelope encryption in slice 6
        String secret = "whsec_" + Base64.getUrlEncoder().withoutPadding().encodeToString(raw);
        Instant updatedAt = jdbc.sql("""
                INSERT INTO webhook_endpoints (merchant_account_id, url, secret) VALUES (?, ?, ?)
                ON CONFLICT (merchant_account_id) DO UPDATE SET url = EXCLUDED.url, secret = EXCLUDED.secret,
                    updated_at = now()
                RETURNING updated_at""")
                .param(merchant).param(url).param(secret)
                .query((rs, n) -> rs.getTimestamp("updated_at").toInstant()).single();
        log.info("webhook configured merchant={}", Mask.tail(merchant));
        return new PutResult(url, secret, updatedAt);
    }

    Optional<EndpointView> view(UUID merchant) {
        return jdbc.sql("SELECT url, updated_at FROM webhook_endpoints WHERE merchant_account_id = ?")
                .param(merchant)
                .query((rs, n) -> new EndpointView(rs.getString("url"), rs.getTimestamp("updated_at").toInstant()))
                .optional();
    }

    /** Used by delivery: the url and secret in force right now. */
    public Optional<Endpoint> find(UUID merchant) {
        return jdbc.sql("SELECT url, secret FROM webhook_endpoints WHERE merchant_account_id = ?")
                .param(merchant)
                .query((rs, n) -> new Endpoint(rs.getString("url"), rs.getString("secret")))
                .optional();
    }

    void delete(UUID merchant) {
        jdbc.sql("DELETE FROM webhook_endpoints WHERE merchant_account_id = ?").param(merchant).update();
        log.info("webhook removed merchant={}", Mask.tail(merchant));
    }
}
