package com.pixwallet.payments.charge;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.pixwallet.messaging.EventEnvelope;
import com.pixwallet.payments.AbstractPaymentsIT;
import java.time.Duration;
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

class RefundIT extends AbstractPaymentsIT {

    @Autowired JdbcClient jdbc;

    static String key() { return "k-" + UUID.randomUUID(); }

    record Paid(UUID chargeId, UUID merchant, UUID payer) {}

    /** A charge driven to PAID through its payment saga. */
    Paid paidCharge(long cents) throws Exception {
        UUID merchant = UUID.randomUUID(), payer = UUID.randomUUID();
        stubAccount(merchant, "MERCHANT", "Loja Devolve");
        stubAccount(payer);
        var created = post("/charges", key(), Map.of("merchantAccountId", merchant, "amountCents", cents));
        assertThat(created.status()).isEqualTo(201);
        UUID chargeId = UUID.fromString(created.body().path("chargeId").asString());
        var paid = post("/charge-payments", key(), Map.of("payerAccountId", payer,
                "brCode", created.body().path("brCode").asString()));
        assertThat(paid.status()).isEqualTo(202);
        UUID transferId = UUID.fromString(paid.body().path("transferId").asString());
        awaitPosted(transferId);
        publish(EventEnvelope.of("LedgerPosted", transferId.toString(),
                Map.of("sagaId", transferId, "postingId", UUID.randomUUID())));
        await().atMost(Duration.ofSeconds(15)).until(() -> charge(chargeId).path("status").asString().equals("PAID"));
        return new Paid(chargeId, merchant, payer);
    }

    tools.jackson.databind.JsonNode charge(UUID id) {
        return httpGet("/charges/" + id).body();
    }

    Http refund(String key, Object chargeId, Object amount) {
        return post("/charges/" + chargeId + "/refunds", key, Map.of("amountCents", amount));
    }

    long refunded(UUID chargeId) {
        return jdbc.sql("SELECT refunded_cents FROM charges WHERE id = ?").param(chargeId).query(Long.class).single();
    }

    /** Test 12: concurrent refunds never exceed the paid amount. */
    @Test
    void concurrentRefundsNeverExceedPaid() throws Exception {
        var p = paidCharge(10_000);
        var go = new CountDownLatch(1);
        var results = new ArrayList<Http>();
        try (var pool = Executors.newFixedThreadPool(10)) {
            var futures = new ArrayList<Future<Http>>();
            for (int i = 0; i < 10; i++) {
                futures.add(pool.submit(() -> { go.await(); return refund(key(), p.chargeId(), 3_000); }));
            }
            go.countDown();
            for (var f : futures) results.add(f.get());
        }
        assertThat(results.stream().filter(r -> r.status() == 202)).hasSize(3);
        assertThat(results.stream().filter(r -> r.status() == 422
                && r.body().path("code").asString().equals("REFUND_EXCEEDS_PAID"))).hasSize(7);
        assertThat(refunded(p.chargeId())).isEqualTo(9_000);
        List<Map<String, Object>> rows = jdbc.sql("SELECT payer_account_id, payee_account_id FROM transfers "
                + "WHERE charge_id = ? AND kind = 'REFUND'").param(p.chargeId()).query().listOfRows();
        assertThat(rows).hasSize(3).allSatisfy(r -> {
            assertThat(r.get("payer_account_id")).isEqualTo(p.merchant());
            assertThat(r.get("payee_account_id")).isEqualTo(p.payer());
        });
        assertThat(charge(p.chargeId()).path("refundableCents").asLong()).isEqualTo(1_000);
    }

    @Test
    void rejectedRefundReleasesAmount() throws Exception {
        var p = paidCharge(10_000);
        var res = refund(key(), p.chargeId(), 10_000);
        assertThat(res.status()).isEqualTo(202);
        assertThat(res.body().path("chargeId").asString()).isEqualTo(p.chargeId().toString());
        UUID refundId = UUID.fromString(res.body().path("transferId").asString());
        assertThat(refunded(p.chargeId())).isEqualTo(10_000);
        assertThat(charge(p.chargeId()).path("refundableCents").asLong()).isZero();

        publish(EventEnvelope.of("LedgerRejected", refundId.toString(),
                Map.of("sagaId", refundId, "reason", "INSUFFICIENT_FUNDS")));
        await().atMost(Duration.ofSeconds(15)).until(() -> refunded(p.chargeId()) == 0);
        var transfer = httpGet("/transfers/" + refundId).body();
        assertThat(transfer.path("status").asString()).isEqualTo("REJECTED_FUNDS");
        assertThat(transfer.path("kind").asString()).isEqualTo("REFUND");
        assertThat(charge(p.chargeId()).path("refundableCents").asLong()).isEqualTo(10_000);

        assertThat(refund(key(), p.chargeId(), 4_000).status()).isEqualTo(202);
    }

    @Test
    void notPaidNotRefundable() {
        UUID merchant = UUID.randomUUID();
        stubAccount(merchant, "MERCHANT", "Loja");
        var created = post("/charges", key(), Map.of("merchantAccountId", merchant, "amountCents", 500));
        String k = key();
        var pending = refund(k, created.body().path("chargeId").asString(), 100);
        assertThat(pending.status()).isEqualTo(422);
        assertThat(pending.body().path("code").asString()).isEqualTo("CHARGE_NOT_REFUNDABLE");
        // stored for the key
        assertThat(refund(k, created.body().path("chargeId").asString(), 100).body()).isEqualTo(pending.body());

        var unknown = refund(key(), UUID.randomUUID(), 100);
        assertThat(unknown.status()).isEqualTo(404);
        assertThat(unknown.body().path("code").asString()).isEqualTo("CHARGE_NOT_FOUND");

        var badId = refund(key(), "not-a-uuid", 100);
        assertThat(badId.status()).isEqualTo(400);
        assertThat(badId.body().path("code").asString()).isEqualTo("INVALID_REQUEST");
        for (Object bad : new Object[] {0, -1, "100", 1.5}) {
            var res = refund(key(), UUID.randomUUID(), bad);
            assertThat(res.status()).as(String.valueOf(bad)).isEqualTo(400);
            assertThat(res.body().path("code").asString()).isEqualTo("INVALID_AMOUNT");
        }
        assertThat(refund(null, UUID.randomUUID(), 100).status()).isEqualTo(400);
    }

    @Test
    void partialRefundsAddUp() throws Exception {
        var p = paidCharge(10_000);
        String k = key();
        var first = refund(k, p.chargeId(), 4_000);
        assertThat(first.status()).isEqualTo(202);
        assertThat(charge(p.chargeId()).path("refundableCents").asLong()).isEqualTo(6_000);
        // a retry with the same key replays, it does not refund twice
        assertThat(refund(k, p.chargeId(), 4_000).body()).isEqualTo(first.body());
        assertThat(refund(key(), p.chargeId(), 6_000).status()).isEqualTo(202);
        assertThat(charge(p.chargeId()).path("refundableCents").asLong()).isZero();
        var over = refund(key(), p.chargeId(), 1);
        assertThat(over.status()).isEqualTo(422);
        assertThat(over.body().path("code").asString()).isEqualTo("REFUND_EXCEEDS_PAID");
        assertThat(refunded(p.chargeId())).isEqualTo(10_000);
    }
}
