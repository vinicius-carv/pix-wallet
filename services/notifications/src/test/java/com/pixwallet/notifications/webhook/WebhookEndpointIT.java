package com.pixwallet.notifications.webhook;

import static org.assertj.core.api.Assertions.assertThat;

import com.pixwallet.notifications.AbstractNotificationsIT;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class WebhookEndpointIT extends AbstractNotificationsIT {

    private static final String URL = "https://93.184.215.14/hook"; // IP literal: validation does no DNS

    private static String path(UUID merchant) {
        return "/merchants/" + merchant + "/webhook";
    }

    private UUID merchant() {
        UUID id = UUID.randomUUID();
        stubAccount(id, "MERCHANT");
        return id;
    }

    @Test
    void putReturnsFreshSecretEachTimeAndGetNeverShowsIt() {
        UUID m = merchant();
        var first = put(path(m), Map.of("url", URL));
        var second = put(path(m), Map.of("url", URL + "2"));

        assertThat(first.status()).isEqualTo(200);
        String s1 = first.body().path("secret").asString(), s2 = second.body().path("secret").asString();
        assertThat(s1).matches("^whsec_[A-Za-z0-9_-]{43}$");
        assertThat(s2).matches("^whsec_[A-Za-z0-9_-]{43}$").isNotEqualTo(s1);
        assertThat(first.body().path("url").asString()).isEqualTo(URL);
        assertThat(Instant.parse(first.body().path("updatedAt").asString())).isNotNull();

        var get = httpGet(path(m));
        assertThat(get.status()).isEqualTo(200);
        assertThat(get.body().has("secret")).isFalse();
        assertThat(get.body().path("url").asString()).isEqualTo(URL + "2");
        assertThat(get.body().has("updatedAt")).isTrue();
    }

    @ParameterizedTest
    @ValueSource(strings = {"http://127.0.0.1/x", "http://169.254.169.254/latest", "http://localhost:8080/",
            "ftp://example.com", "https://user:pw@example.com"})
    void internalOrMalformedUrlsAreRejectedAndNothingIsStored(String url) {
        UUID m = merchant();
        var r = put(path(m), Map.of("url", url));

        assertThat(r.status()).isEqualTo(400);
        assertThat(r.body().path("code").asString()).isEqualTo("INVALID_WEBHOOK_URL");
        assertThat(httpGet(path(m)).status()).isEqualTo(404);
    }

    @Test
    void urlOf2049CharsIsRejected() {
        UUID m = merchant();
        String base = "https://93.184.215.14/";
        var r = put(path(m), Map.of("url", base + "a".repeat(2049 - base.length())));

        assertThat(r.status()).isEqualTo(400);
        assertThat(r.body().path("code").asString()).isEqualTo("INVALID_WEBHOOK_URL");
        assertThat(httpGet(path(m)).status()).isEqualTo(404);
    }

    @Test
    void missingUrlIsInvalidRequest() {
        var r = put(path(merchant()), Map.of("other", "x"));
        assertThat(r.status()).isEqualTo(400);
        assertThat(r.body().path("code").asString()).isEqualTo("INVALID_REQUEST");
    }

    @Test
    void personAccountIsNotAMerchant() {
        UUID id = UUID.randomUUID();
        stubAccount(id, "PERSON");
        var r = put(path(id), Map.of("url", URL));
        assertThat(r.status()).isEqualTo(422);
        assertThat(r.body().path("code").asString()).isEqualTo("NOT_A_MERCHANT");
    }

    @Test
    void unknownAccountIs404() {
        UUID id = UUID.randomUUID();
        stubAccountStatus(id, 404, "{\"code\":\"ACCOUNT_NOT_FOUND\",\"message\":\"x\"}");
        var r = put(path(id), Map.of("url", URL));
        assertThat(r.status()).isEqualTo(404);
        assertThat(r.body().path("code").asString()).isEqualTo("ACCOUNT_NOT_FOUND");
    }

    @Test
    void accountsDownIs503() {
        UUID id = UUID.randomUUID();
        stubAccountStatus(id, 503, "down");
        var r = put(path(id), Map.of("url", URL));
        assertThat(r.status()).isEqualTo(503);
        assertThat(r.body().path("code").asString()).isEqualTo("ACCOUNTS_UNAVAILABLE");
    }

    @Test
    void deleteRemovesTheWebhookAndIsIdempotent() {
        UUID m = merchant();
        put(path(m), Map.of("url", URL));

        assertThat(httpDelete(path(m)).status()).isEqualTo(204);
        var get = httpGet(path(m));
        assertThat(get.status()).isEqualTo(404);
        assertThat(get.body().path("code").asString()).isEqualTo("WEBHOOK_NOT_CONFIGURED");
        assertThat(httpDelete(path(m)).status()).isEqualTo(204);
    }

    @Test
    void notificationsAreNewestFirstAndLimitIsValidated() {
        UUID acc = UUID.randomUUID();
        Instant base = Instant.parse("2026-12-18T10:00:00Z");
        for (int i = 0; i < 3; i++) {
            jdbc.sql("INSERT INTO notifications (id, account_id, type, amount_cents, created_at) VALUES (?, ?, ?, ?, ?)")
                    .param(UUID.randomUUID()).param(acc).param("T" + i).param(100L + i)
                    .param(java.sql.Timestamp.from(base.plus(i, ChronoUnit.MINUTES))).update();
        }
        var all = httpGet("/accounts/" + acc + "/notifications");
        assertThat(all.status()).isEqualTo(200);
        assertThat(all.body().valueStream().map(n -> n.path("type").asString())).containsExactly("T2", "T1", "T0");
        assertThat(all.body().get(0).path("amountCents").asLong()).isEqualTo(102);
        assertThat(all.body().get(0).has("notificationId")).isTrue();
        assertThat(httpGet("/accounts/" + acc + "/notifications?limit=2").body()).hasSize(2);
        for (String bad : new String[] {"0", "51", "abc"}) {
            var r = httpGet("/accounts/" + acc + "/notifications?limit=" + bad);
            assertThat(r.status()).as(bad).isEqualTo(400);
            assertThat(r.body().path("code").asString()).isEqualTo("INVALID_REQUEST");
        }
        assertThat(httpGet("/accounts/" + acc + "/notifications?limit=50").status()).isEqualTo(200);
        assertThat(httpGet("/merchants/" + acc + "/webhook/deliveries?limit=101").status()).isEqualTo(400);
        assertThat(httpGet("/merchants/" + acc + "/webhook/deliveries?limit=0").status()).isEqualTo(400);
    }
}
