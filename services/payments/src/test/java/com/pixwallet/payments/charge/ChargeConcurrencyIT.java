package com.pixwallet.payments.charge;

import static org.assertj.core.api.Assertions.assertThat;

import com.pixwallet.payments.AbstractPaymentsIT;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;

class ChargeConcurrencyIT extends AbstractPaymentsIT {

    @Autowired JdbcClient jdbc;
    @Autowired ChargeRepository charges;
    @Autowired ChargeExpiryJob expiryJob;

    UUID merchant() {
        UUID id = UUID.randomUUID();
        stubAccount(id, "MERCHANT", "Loja Concorrente");
        return id;
    }

    String status(UUID id) {
        return jdbc.sql("SELECT status FROM charges WHERE id = ?").param(id).query(String.class).single();
    }

    /** Runs both tasks released together by one latch. */
    static <A, B> Map.Entry<A, B> race(Callable<A> a, Callable<B> b) throws Exception {
        var go = new CountDownLatch(1);
        try (var pool = Executors.newFixedThreadPool(2)) {
            Future<A> fa = pool.submit(() -> { go.await(); return a.call(); });
            Future<B> fb = pool.submit(() -> { go.await(); return b.call(); });
            go.countDown();
            return Map.entry(fa.get(), fb.get());
        }
    }

    /** Test 5: two payers on the same charge, exactly one payment saga. */
    @Test
    void twoPayersOnePaid() throws Exception {
        UUID merchant = merchant();
        for (int round = 0; round < 20; round++) {
            var created = post("/charges", "k-" + UUID.randomUUID(), Map.of("merchantAccountId", merchant, "amountCents", 700));
            assertThat(created.status()).isEqualTo(201);
            UUID chargeId = UUID.fromString(created.body().path("chargeId").asString());
            String brCode = created.body().path("brCode").asString();
            UUID p1 = UUID.randomUUID(), p2 = UUID.randomUUID();
            stubAccount(p1);
            stubAccount(p2);

            var r = race(
                    () -> post("/charge-payments", "k-" + UUID.randomUUID(), Map.of("payerAccountId", p1, "brCode", brCode)),
                    () -> post("/charge-payments", "k-" + UUID.randomUUID(), Map.of("payerAccountId", p2, "brCode", brCode)));
            var statuses = List.of(r.getKey().status(), r.getValue().status());
            assertThat(statuses).as("round " + round).containsExactlyInAnyOrder(202, 409);
            var loser = r.getKey().status() == 409 ? r.getKey() : r.getValue();
            assertThat(loser.body().path("code").asString()).isEqualTo("CHARGE_NOT_PAYABLE");
            assertThat(jdbc.sql("SELECT count(*) FROM transfers WHERE charge_id = ? AND kind = 'CHARGE_PAYMENT'")
                    .param(chargeId).query(Long.class).single()).as("round " + round).isEqualTo(1);
            assertThat(status(chargeId)).isEqualTo("PAYING");
        }
    }

    /** Test 6: payment and expiry race on the same charge at its expiry instant; exactly one wins. */
    @Test
    void paymentRacingExpiry() throws Exception {
        UUID merchant = UUID.randomUUID();
        int paid = 0, expired = 0;
        for (int round = 0; round < 50; round++) {
            // far in the past, so no other test's charge is due at T
            Instant t = Instant.parse("2020-01-01T00:00:00Z").plusSeconds(round);
            UUID id = UUID.randomUUID();
            charges.insert(id, merchant, 500, null, BrCode.encode(id, 500, "X", "Y"), t.minusSeconds(60), t);

            var r = race(
                    () -> charges.markPaying(id, UUID.randomUUID(), UUID.randomUUID(), t.minusMillis(1)),
                    () -> charges.expireDue(t, 100).contains(id));
            assertThat(r.getKey() ^ r.getValue()).as("round " + round + " " + r).isTrue();
            assertThat(status(id)).isEqualTo(r.getKey() ? "PAYING" : "EXPIRED");
            if (r.getKey()) paid++; else expired++;
        }
        System.out.printf("paymentRacingExpiry: paying won %d, expiry won %d%n", paid, expired);
    }

    @Test
    void expiryJobEmitsEvent() {
        var created = post("/charges", "k-" + UUID.randomUUID(), Map.of("merchantAccountId", merchant(), "amountCents", 300,
                "expiresInMinutes", 5));
        UUID id = UUID.fromString(created.body().path("chargeId").asString());
        expiryJob.runOnce();
        assertThat(status(id)).isEqualTo("PENDING");

        clock.advance(Duration.ofMinutes(5).plusSeconds(1));
        expiryJob.runOnce();
        assertThat(status(id)).isEqualTo("EXPIRED");
        expiryJob.runOnce();
        assertThat(jdbc.sql("SELECT count(*) FROM outbox WHERE topic = 'payments.events' AND msg_key = ? "
                        + "AND envelope->>'type' = 'ChargeExpired'")
                .param(id.toString()).query(Long.class).single()).isEqualTo(1);
        var view = httpGet("/charges/" + id).body();
        assertThat(view.path("status").asString()).isEqualTo("EXPIRED");
        assertThat(view.path("refundableCents").asLong()).isZero();
    }
}
