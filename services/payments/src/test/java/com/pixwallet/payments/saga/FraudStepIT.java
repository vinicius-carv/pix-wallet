package com.pixwallet.payments.saga;

import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.okJson;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.pixwallet.messaging.EventEnvelope;
import com.pixwallet.payments.AbstractPaymentsIT;
import com.pixwallet.payments.charge.ChargeExpiryJob;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;

class FraudStepIT extends AbstractPaymentsIT {

    /** 21:00 in Sao Paulo (UTC-3). */
    static final Instant NIGHT = Instant.parse("2026-12-18T00:00:00Z");

    @Autowired ChargeExpiryJob expiryJob;
    @Autowired @Qualifier("outboxKafkaTemplate") KafkaTemplate<String, String> kafka;

    static String key() { return "k-" + UUID.randomUUID(); }

    static UUID person() {
        UUID id = UUID.randomUUID();
        stubAccount(id);
        return id;
    }

    static String payeeKey() {
        String pix = "fraud-" + UUID.randomUUID() + "@mail.com";
        ACCOUNTS.stubFor(get(urlPathEqualTo("/pix-keys/" + pix.replace("@", "%40")))
                .willReturn(okJson("{\"accountId\":\"" + UUID.randomUUID() + "\",\"holderNameMasked\":\"B** C****\"}")));
        return pix;
    }

    Http transfer(UUID payer, long cents) {
        return post("/transfers", key(), Map.of("payerAccountId", payer, "pixKey", payeeKey(), "amountCents", cents));
    }

    static UUID id(Http res) {
        assertThat(res.status()).as(String.valueOf(res.body())).isEqualTo(202);
        return UUID.fromString(res.body().path("transferId").asString());
    }

    String status(UUID id) {
        return itJdbc.sql("SELECT status FROM transfers WHERE id = ?").param(id).query(String.class).single();
    }

    void awaitStatus(UUID id, String expected) {
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(status(id)).isEqualTo(expected));
    }

    Long reserved(UUID payer) {
        return itJdbc.sql("SELECT coalesce(sum(reserved_cents), 0) FROM night_limit_usage WHERE account_id = ?")
                .param(payer).query(Long.class).single();
    }

    /** Instant, race-free count of commands payments enqueued for a saga (outbox rows are never deleted). */
    long enqueued(String type, UUID saga) {
        return itJdbc.sql("SELECT count(*) FROM outbox WHERE envelope->>'type' = ? "
                        + "AND envelope->'payload'->>'sagaId' = ?")
                .param(type).param(saga.toString()).query(Long.class).single();
    }

    void fraudApproved(UUID saga, UUID payer) throws Exception {
        var env = EventEnvelope.of("FraudApproved", saga.toString(), Map.of("sagaId", saga, "score", 0));
        kafka.send("fraud.events", payer.toString(), TEST_JSON.writeValueAsString(env)).get();
    }

    @Test
    void transferWaitsForFraudThenPosts() throws Exception {
        UUID payer = person();
        FraudStub.silence(payer);
        var res = transfer(payer, 500);
        UUID id = id(res);
        assertThat(res.body().path("status").asString()).isEqualTo("FRAUD_PENDING");
        // checked on the outbox and approved at once: the silenced saga times out a few seconds after creation
        assertThat(enqueued("FraudCheckRequested", id)).isGreaterThanOrEqualTo(1);
        assertThat(enqueued("LedgerPostRequested", id)).isZero();

        fraudApproved(id, payer);

        // the saga timeout may re-emit the post while the test waits for a ledger reply that never comes
        assertThat(read("ledger.commands", ofType("LedgerPostRequested", id), 1)).isNotEmpty();
        assertThat(status(id)).isIn("POST_REQUESTED", "CANCEL_REQUESTED");
    }

    @Test
    void fraudCheckCarriesTheSagaFacts() {
        UUID payer = person();
        FraudStub.silence(payer);
        UUID id = id(transfer(payer, 777));

        var cmd = read("fraud.commands", ofType("FraudCheckRequested", id), 1).get(0);
        assertThat(cmd.key()).isEqualTo(payer.toString());
        var p = json(cmd).path("payload");
        assertThat(p.path("kind").asString()).isEqualTo("TRANSFER");
        assertThat(p.path("payerAccountId").asString()).isEqualTo(payer.toString());
        assertThat(p.path("amountCents").asLong()).isEqualTo(777);
        assertThat(Instant.parse(p.path("requestedAt").asString())).isEqualTo(DAYTIME);
    }

    @Test
    void fraudRejectionEndsSagaWithoutLedgerCommand() {
        UUID payer = person();
        FraudStub.reject(payer);
        UUID id = id(transfer(payer, 500));

        awaitStatus(id, "REJECTED_FRAUD");
        var view = httpGet("/transfers/" + id).body();
        assertThat(view.path("failureReason").asString()).isEqualTo("FRAUD_SUSPECTED");
        assertThat(view.path("terminal").asBoolean()).isTrue();
        assertThat(enqueued("LedgerPostRequested", id)).isZero();
        var failed = read("payments.events", ofType("TransferFailed", id), 1);
        assertThat(failed).hasSize(1);
        var p = json(failed.get(0)).path("payload");
        assertThat(p.path("payerAccountId").asString()).isEqualTo(payer.toString());
        assertThat(p.path("payeeAccountId").asString()).isNotBlank();
        assertThat(p.path("amountCents").asLong()).isEqualTo(500);
        assertThat(p.path("reason").asString()).isEqualTo("FRAUD_SUSPECTED");
    }

    @Test
    void rejectedChargePaymentReturnsChargeToPending() {
        UUID merchant = UUID.randomUUID(), payer = person();
        stubAccount(merchant, "MERCHANT", "Loja");
        FraudStub.reject(payer);
        var created = post("/charges", key(), Map.of("merchantAccountId", merchant, "amountCents", 900));
        UUID chargeId = UUID.fromString(created.body().path("chargeId").asString());
        String brCode = created.body().path("brCode").asString();

        UUID id = id(post("/charge-payments", key(), Map.of("payerAccountId", payer, "brCode", brCode)));
        awaitStatus(id, "REJECTED_FRAUD");

        assertThat(httpGet("/charges/" + chargeId).body().path("status").asString()).isEqualTo("PENDING");
        UUID other = person();
        assertThat(id(post("/charge-payments", key(), Map.of("payerAccountId", other, "brCode", brCode)))).isNotNull();
    }

    @Test
    void rejectionReleasesNightLimit() {
        clock.set(NIGHT);
        UUID payer = person();
        FraudStub.reject(payer);
        UUID id = id(transfer(payer, 60_000));
        assertThat(reserved(payer)).isEqualTo(60_000);

        awaitStatus(id, "REJECTED_FRAUD");
        assertThat(reserved(payer)).isZero();
        assertThat(transfer(payer, 100_000).status()).isEqualTo(202);
    }

    @Test
    void fraudTimeoutFailsAndReleasesLimit() {
        clock.set(NIGHT);
        UUID payer = person();
        FraudStub.silence(payer);
        UUID id = id(transfer(payer, 60_000));

        awaitStatus(id, "FAILED");
        assertThat(httpGet("/transfers/" + id).body().path("failureReason").asString()).isEqualTo("FRAUD_TIMEOUT");
        assertThat(read("fraud.commands", ofType("FraudCheckRequested", id), 3)).hasSize(3);
        assertThat(reserved(payer)).isZero();
        assertThat(enqueued("LedgerPostRequested", id)).isZero();
        var failed = read("payments.events", ofType("TransferFailed", id), 1);
        assertThat(failed).hasSize(1);
        assertThat(json(failed.get(0)).path("payload").path("reason").asString()).isEqualTo("FRAUD_TIMEOUT");
    }

    @Test
    void lateApprovalAfterTimeoutIsIgnored() throws Exception {
        UUID payer = person();
        FraudStub.silence(payer);
        UUID id = id(transfer(payer, 500));
        awaitStatus(id, "FAILED");

        fraudApproved(id, payer);

        Thread.sleep(3000);
        assertThat(status(id)).isEqualTo("FAILED");
        assertThat(enqueued("LedgerPostRequested", id)).isZero();
    }

    @Test
    void depositAndRefundSkipFraud() throws Exception {
        UUID account = person();
        var dep = post("/deposits", key(), Map.of("accountId", account, "amountCents", 900));
        UUID depositId = id(dep);
        assertThat(dep.body().path("status").asString()).isEqualTo("POST_REQUESTED");

        UUID merchant = UUID.randomUUID(), payer = person();
        stubAccount(merchant, "MERCHANT", "Loja");
        var created = post("/charges", key(), Map.of("merchantAccountId", merchant, "amountCents", 1000));
        UUID chargeId = UUID.fromString(created.body().path("chargeId").asString());
        UUID payId = id(post("/charge-payments", key(),
                Map.of("payerAccountId", payer, "brCode", created.body().path("brCode").asString())));
        awaitPosted(payId);
        publish(EventEnvelope.of("LedgerPosted", payId.toString(), Map.of("sagaId", payId, "postingId", UUID.randomUUID())));
        await().atMost(Duration.ofSeconds(15)).until(() ->
                httpGet("/charges/" + chargeId).body().path("status").asString().equals("PAID"));

        var refund = post("/charges/" + chargeId + "/refunds", key(), Map.of("amountCents", 400));
        UUID refundId = id(refund);
        assertThat(refund.body().path("status").asString()).isEqualTo("POST_REQUESTED");

        assertThat(enqueued("FraudCheckRequested", depositId)).isZero();
        assertThat(enqueued("FraudCheckRequested", refundId)).isZero();
        assertThat(enqueued("FraudCheckRequested", payId)).isGreaterThanOrEqualTo(1);
    }

    @Test
    void chargeExpiredCarriesMerchantAndAmount() {
        UUID merchant = UUID.randomUUID();
        stubAccount(merchant, "MERCHANT", "Loja");
        var created = post("/charges", key(), Map.of("merchantAccountId", merchant, "amountCents", 321,
                "expiresInMinutes", 5));
        UUID chargeId = UUID.fromString(created.body().path("chargeId").asString());

        clock.advance(Duration.ofMinutes(5).plusSeconds(1));
        expiryJob.runOnce();

        var events = read("payments.events", r -> json(r).path("type").asString().equals("ChargeExpired")
                && r.key().equals(chargeId.toString()), 1);
        assertThat(events).hasSize(1);
        var p = json(events.get(0)).path("payload");
        assertThat(p.path("merchantAccountId").asString()).isEqualTo(merchant.toString());
        assertThat(p.path("amountCents").asLong()).isEqualTo(321);
    }
}
