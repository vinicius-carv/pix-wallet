package com.pixwallet.payments.limit;

import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.okJson;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.pixwallet.messaging.EventEnvelope;
import com.pixwallet.payments.AbstractPaymentsIT;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;

class NightLimitIT extends AbstractPaymentsIT {

    /** 20:30 in Sao Paulo (UTC-3). */
    static final Instant NIGHT = Instant.parse("2026-12-17T23:30:00Z");

    @Autowired JdbcClient jdbc;

    /** A payee reachable through a unique PIX key. */
    static String payeeKey() {
        String pix = "night-" + UUID.randomUUID() + "@mail.com";
        ACCOUNTS.stubFor(get(urlPathEqualTo("/pix-keys/" + pix.replace("@", "%40")))
                .willReturn(okJson("{\"accountId\":\"" + UUID.randomUUID() + "\",\"holderNameMasked\":\"B** C****\"}")));
        return pix;
    }

    Http transfer(UUID payer, String pix, long cents) {
        return post("/transfers", "k-" + UUID.randomUUID(),
                Map.of("payerAccountId", payer, "pixKey", pix, "amountCents", cents));
    }

    Long reserved(UUID payer) {
        return jdbc.sql("SELECT sum(reserved_cents) FROM night_limit_usage WHERE account_id = ?")
                .param(payer).query(Long.class).single();
    }

    long usageRows(UUID payer) {
        return jdbc.sql("SELECT count(*) FROM night_limit_usage WHERE account_id = ?")
                .param(payer).query(Long.class).single();
    }

    @Test
    void concurrentTransfersNeverExceedLimit() throws Exception {
        clock.set(NIGHT);
        UUID payer = UUID.randomUUID();
        stubAccount(payer);
        String pix = payeeKey();

        var start = new CountDownLatch(1);
        List<Future<Http>> futures = new ArrayList<>();
        try (var pool = Executors.newFixedThreadPool(20)) {
            for (int i = 0; i < 20; i++) {
                futures.add(pool.submit(() -> {
                    start.await();
                    return transfer(payer, pix, 7_000);
                }));
            }
            start.countDown();
        }
        List<Http> results = new ArrayList<>();
        for (var f : futures) results.add(f.get());

        assertThat(results).filteredOn(r -> r.status() == 202).hasSize(14);
        assertThat(results).filteredOn(r -> r.status() == 422)
                .hasSize(6)
                .allSatisfy(r -> assertThat(r.body().path("code").asString()).isEqualTo("NIGHT_LIMIT_EXCEEDED"));
        assertThat(reserved(payer)).isEqualTo(98_000);
        assertThat(jdbc.sql("SELECT count(*) FROM transfers WHERE payer_account_id = ?").param(payer)
                .query(Long.class).single()).isEqualTo(14);
        assertThat(jdbc.sql("SELECT count(DISTINCT envelope->'payload'->>'sagaId') FROM outbox WHERE envelope->>'type' = 'FraudCheckRequested' AND envelope->'payload'->>'payerAccountId' = ?")
                .param(payer.toString()).query(Long.class).single()).isEqualTo(14);
    }

    @Test
    void refusalIsStoredAndReplayed() {
        clock.set(NIGHT);
        UUID payer = UUID.randomUUID();
        stubAccount(payer);
        String pix = payeeKey(), key = "k-" + UUID.randomUUID();
        var body = Map.<String, Object>of("payerAccountId", payer, "pixKey", pix, "amountCents", 100_001);

        var first = post("/transfers", key, body);
        assertThat(first.status()).isEqualTo(422);
        assertThat(first.body().path("code").asString()).isEqualTo("NIGHT_LIMIT_EXCEEDED");
        clock.set(DAYTIME); // a replay returns the stored answer, not a new decision
        var replay = post("/transfers", key, body);
        assertThat(replay.status()).isEqualTo(422);
        assertThat(replay.body()).isEqualTo(first.body());
        // the refusal rolls back the whole start transaction: not even an empty usage row is left
        assertThat(usageRows(payer)).isZero();
    }

    @Test
    void daytimeHasNoLimit() {
        clock.set(Instant.parse("2026-12-17T18:00:00Z")); // 15:00 local
        UUID payer = UUID.randomUUID();
        stubAccount(payer);
        String pix = payeeKey();

        assertThat(transfer(payer, pix, 60_000).status()).isEqualTo(202);
        assertThat(transfer(payer, pix, 60_000).status()).isEqualTo(202);
        assertThat(usageRows(payer)).isZero();
    }

    @Test
    void merchantPayerHasNoLimit() {
        clock.set(Instant.parse("2026-12-18T00:00:00Z")); // 21:00 local
        UUID payer = UUID.randomUUID();
        stubAccount(payer, "MERCHANT");

        assertThat(transfer(payer, payeeKey(), 150_000).status()).isEqualTo(202);
        assertThat(usageRows(payer)).isZero();
    }

    @Test
    void failedSagaReleasesReservation() throws Exception {
        clock.set(NIGHT);
        UUID payer = UUID.randomUUID();
        stubAccount(payer);
        String pix = payeeKey();

        var res = transfer(payer, pix, 60_000);
        assertThat(res.status()).isEqualTo(202);
        UUID id = UUID.fromString(res.body().path("transferId").asString());
        assertThat(reserved(payer)).isEqualTo(60_000);
        assertThat(transfer(payer, pix, 90_000).status()).isEqualTo(422);

        var rejected = EventEnvelope.of("LedgerRejected", id.toString(), Map.of("sagaId", id, "reason", "INSUFFICIENT_FUNDS"));
        awaitPosted(id);
        publish(rejected);
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(jdbc.sql(
                "SELECT status FROM transfers WHERE id = ?").param(id).query(String.class).single())
                .isEqualTo("REJECTED_FUNDS"));
        assertThat(reserved(payer)).isZero();

        publish(rejected); // a duplicate reply must not release twice (the CHECK would also refuse it)
        Thread.sleep(1000);
        assertThat(reserved(payer)).isZero();
        assertThat(transfer(payer, pix, 90_000).status()).isEqualTo(202);
        assertThat(reserved(payer)).isEqualTo(90_000);
    }

    @Test
    void completedSagaKeepsReservation() throws Exception {
        clock.set(NIGHT);
        UUID payer = UUID.randomUUID();
        stubAccount(payer);
        var res = transfer(payer, payeeKey(), 40_000);
        UUID id = UUID.fromString(res.body().path("transferId").asString());

        awaitPosted(id);
        publish(EventEnvelope.of("LedgerPosted", id.toString(), Map.of("sagaId", id, "postingId", UUID.randomUUID())));
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(jdbc.sql(
                "SELECT status FROM transfers WHERE id = ?").param(id).query(String.class).single())
                .isEqualTo("COMPLETED"));
        assertThat(reserved(payer)).isEqualTo(40_000);
    }
}
