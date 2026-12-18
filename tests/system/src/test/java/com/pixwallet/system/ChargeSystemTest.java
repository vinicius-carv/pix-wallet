package com.pixwallet.system;

import static com.pixwallet.system.SystemHarness.Service.LEDGER;
import static com.pixwallet.system.SystemHarness.Service.PAYMENTS;
import static com.pixwallet.system.SystemHarness.accounts;
import static com.pixwallet.system.SystemHarness.bean;
import static com.pixwallet.system.SystemHarness.chargeStatus;
import static com.pixwallet.system.SystemHarness.createCharge;
import static com.pixwallet.system.SystemHarness.createMerchant;
import static com.pixwallet.system.SystemHarness.ledger;
import static com.pixwallet.system.SystemHarness.pay;
import static com.pixwallet.system.SystemHarness.payments;
import static com.pixwallet.system.SystemHarness.refund;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.pixwallet.ledger.posting.InvariantChecker;
import com.pixwallet.messaging.outbox.OutboxRelay;
import com.pixwallet.system.SystemHarness.Http;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.function.Function;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Charges, QR payments and refunds across accounts, payments and ledger. */
class ChargeSystemTest {

    @AfterEach
    void ledgerStaysBalanced() {
        SystemHarness.unpauseKafka();
        for (var s : SystemHarness.Service.values()) SystemHarness.ensureRunning(s);
        bean(PAYMENTS, OutboxRelay.class).resume();
        assertThat(bean(LEDGER, InvariantChecker.class).violations()).isEmpty();
    }

    @Test
    void qrChargeEndToEnd() {
        String payer = person("Ana Souza");
        String merchant = createMerchant("Loja Central");
        fund(payer, 50_000);

        ChargeRef c = charge(merchant, 12_345);
        Http paid = pay(payer, c.brCode);
        assertThat(paid.status()).as("pay: %s", paid.body()).isEqualTo(202);
        awaitCharge(c.id, "PAID", 30);

        awaitBalance(payer, 37_655);
        awaitBalance(merchant, 12_345);
    }

    @Test
    void twoPayersSameChargeOneDebit() {
        String p1 = person("Ana Souza");
        String p2 = person("Bia Lima");
        String merchant = createMerchant("Loja Central");
        fund(p1, 20_000);
        fund(p2, 20_000);

        ChargeRef c = charge(merchant, 5_000);
        List<Http> res = parallel(2, i -> pay(i == 0 ? p1 : p2, c.brCode));

        assertThat(res.stream().map(Http::status)).containsExactlyInAnyOrder(202, 409);
        Http loserRes = res.stream().filter(r -> r.status() == 409).findFirst().orElseThrow();
        assertThat(loserRes.body().path("code").asString()).isEqualTo("CHARGE_NOT_PAYABLE");
        String winner = res.get(0).status() == 202 ? p1 : p2;
        String loser = winner.equals(p1) ? p2 : p1;
        awaitCharge(c.id, "PAID", 30);
        awaitBalance(merchant, 5_000);
        awaitBalance(winner, 15_000);
        awaitBalance(loser, 20_000);
    }

    @Test
    void concurrentRefundsEndToEnd() {
        String payer = person("Ana Souza");
        String merchant = createMerchant("Loja Central");
        fund(payer, 50_000);
        ChargeRef c = charge(merchant, 10_000);
        assertThat(pay(payer, c.brCode).status()).isEqualTo(202);
        awaitCharge(c.id, "PAID", 30);
        awaitBalance(merchant, 10_000);

        List<Http> res = parallel(10, i -> refund(c.id, 3_000));
        List<String> accepted = res.stream().filter(r -> r.status() == 202)
                .map(r -> r.body().path("transferId").asString()).toList();
        assertThat(accepted).hasSize(3);
        res.stream().filter(r -> r.status() != 202).forEach(r -> {
            assertThat(r.status()).isEqualTo(422);
            assertThat(r.body().path("code").asString()).isEqualTo("REFUND_EXCEEDS_PAID");
        });
        assertThat(res.stream().filter(r -> r.status() == 422)).hasSize(7);

        await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(300)).untilAsserted(() ->
                assertThat(accepted).allSatisfy(id -> assertThat(transferStatus(id)).isEqualTo("COMPLETED")));
        awaitBalance(merchant, 1_000);
        awaitBalance(payer, 50_000 - 10_000 + 9_000);
        var ch = payments().get("/charges/" + c.id).body();
        assertThat(ch.path("refundedCents").asLong()).isEqualTo(9_000);
        assertThat(ch.path("refundableCents").asLong()).isEqualTo(1_000);
    }

    @Test
    void refundFailsWhenMerchantSpentMoney() {
        String payer = person("Ana Souza");
        String other = person("Bia Lima");
        String merchant = createMerchant("Loja Central");
        fund(payer, 20_000);
        ChargeRef c = charge(merchant, 10_000);
        assertThat(pay(payer, c.brCode).status()).isEqualTo(202);
        awaitCharge(c.id, "PAID", 30);
        awaitBalance(merchant, 10_000);

        String email = "u" + UUID.randomUUID().toString().substring(0, 8) + "@mail.com";
        assertThat(accounts().post("/accounts/" + other + "/pix-keys", Map.of("type", "EMAIL", "value", email))
                .status()).isEqualTo(201);
        Http spend = payments().post("/transfers", UUID.randomUUID().toString(),
                Map.of("payerAccountId", merchant, "pixKey", email, "amountCents", 10_000));
        assertThat(spend.status()).as("spend: %s", spend.body()).isEqualTo(202);
        awaitTransfer(spend.body().path("transferId").asString(), "COMPLETED");
        awaitBalance(merchant, 0);

        Http r = refund(c.id, 5_000);
        assertThat(r.status()).as("refund: %s", r.body()).isEqualTo(202);
        awaitTransfer(r.body().path("transferId").asString(), "REJECTED_FUNDS");
        await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(200)).untilAsserted(() ->
                assertThat(payments().get("/charges/" + c.id).body().path("refundedCents").asLong()).isZero());
        assertThat(chargeStatus(c.id)).isEqualTo("PAID");
        assertThat(balance(merchant)).isZero();
        assertThat(balance(other)).isEqualTo(10_000);
        assertThat(balance(payer)).isEqualTo(10_000);
    }

    // ---- helpers ----

    private record ChargeRef(String id, String brCode) {}

    private ChargeRef charge(String merchant, long cents) {
        Http r = createCharge(merchant, cents);
        assertThat(r.status()).as("create charge: %s", r.body()).isEqualTo(201);
        return new ChargeRef(r.body().path("chargeId").asString(), r.body().path("brCode").asString());
    }

    private String person(String name) {
        Http r = accounts().post("/accounts", Map.of("holderName", name, "cpf", MoneyPathSystemTest.cpf()));
        assertThat(r.status()).as("create account: %s", r.body()).isEqualTo(201);
        return r.body().path("accountId").asString();
    }

    private void fund(String accountId, long cents) {
        Http r = payments().post("/deposits", UUID.randomUUID().toString(),
                Map.of("accountId", accountId, "amountCents", cents));
        assertThat(r.status()).as("deposit: %s", r.body()).isEqualTo(202);
        awaitTransfer(r.body().path("transferId").asString(), "COMPLETED");
    }

    private static String transferStatus(String id) {
        return payments().get("/transfers/" + id).body().path("status").asString();
    }

    private void awaitTransfer(String id, String expected) {
        await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(200))
                .untilAsserted(() -> assertThat(transferStatus(id)).isEqualTo(expected));
    }

    private void awaitCharge(String id, String expected, int seconds) {
        await().atMost(Duration.ofSeconds(seconds)).pollInterval(Duration.ofMillis(200))
                .untilAsserted(() -> assertThat(chargeStatus(id)).isEqualTo(expected));
    }

    private void awaitBalance(String accountId, long expected) {
        await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(200))
                .untilAsserted(() -> assertThat(balance(accountId)).isEqualTo(expected));
    }

    private static long balance(String accountId) {
        return ledger().get("/accounts/" + accountId + "/balance").body().path("balanceCents").asLong();
    }

    private static <T> List<T> parallel(int n, Function<Integer, T> call) {
        var start = new CountDownLatch(1);
        try (var pool = Executors.newFixedThreadPool(n)) {
            var futures = IntStream.range(0, n)
                    .mapToObj(i -> CompletableFuture.supplyAsync(() -> {
                        try {
                            start.await();
                        } catch (InterruptedException e) {
                            throw new IllegalStateException(e);
                        }
                        return call.apply(i);
                    }, pool)).toList();
            try {
                Thread.sleep(300); // let every worker park on the latch
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
            start.countDown();
            return futures.stream().map(CompletableFuture::join).toList();
        }
    }
}
