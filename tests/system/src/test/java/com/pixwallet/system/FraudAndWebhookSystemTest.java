package com.pixwallet.system;

import static com.pixwallet.system.SystemHarness.Service.LEDGER;
import static com.pixwallet.system.SystemHarness.accounts;
import static com.pixwallet.system.SystemHarness.bean;
import static com.pixwallet.system.SystemHarness.createCharge;
import static com.pixwallet.system.SystemHarness.createMerchant;
import static com.pixwallet.system.SystemHarness.ledger;
import static com.pixwallet.system.SystemHarness.notifications;
import static com.pixwallet.system.SystemHarness.pay;
import static com.pixwallet.system.SystemHarness.payments;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.pixwallet.ledger.posting.InvariantChecker;
import com.pixwallet.system.SystemHarness.Http;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HexFormat;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/** The fraud step in the saga and the notifications service (in-app + signed webhooks), end to end. */
class FraudAndWebhookSystemTest {

    @AfterEach
    void ledgerStaysBalanced() {
        SystemHarness.startFraud();
        for (var s : SystemHarness.Service.values()) SystemHarness.ensureRunning(s);
        assertThat(bean(LEDGER, InvariantChecker.class).violations()).isEmpty();
    }

    @Test
    void transferPassesFraudAndCompletes() {
        String ana = person("Ana Souza");
        String bia = person("Bia Lima");
        String key = emailKey(bia);
        fund(ana, 10_000);

        String id = transfer(ana, key, 2_500);
        awaitStatus(id, "COMPLETED", 30);
        awaitBalance(ana, 7_500);
        awaitBalance(bia, 2_500);
    }

    @Test
    void transferAboveFraudLimitIsRejectedAndMovesNoMoney() {
        String ana = person("Ana Souza");
        String bia = person("Bia Lima");
        String key = emailKey(bia);
        fund(ana, 7_000_000);

        String id = transfer(ana, key, 6_000_000);
        awaitStatus(id, "REJECTED_FRAUD", 30);
        assertThat(payments().get("/transfers/" + id).body().path("failureReason").asString())
                .isEqualTo("FRAUD_SUSPECTED");
        assertThat(balance(ana)).isEqualTo(7_000_000);
        assertThat(balance(bia)).isZero();
        assertThat(bean(LEDGER, InvariantChecker.class).violations()).isEmpty();
        awaitNotification(ana, "TRANSFER_FAILED");
    }

    /** Failure test 10: the fraud service is down, the saga fails closed, and recovers once it is back. */
    @Test
    void fraudDownFailsSagaThenRecovers() {
        String ana = person("Ana Souza");
        String bia = person("Bia Lima");
        String key = emailKey(bia);
        fund(ana, 10_000);

        SystemHarness.stopFraud();
        String failed = transfer(ana, key, 1_000);
        awaitStatus(failed, "FAILED", 15);
        assertThat(payments().get("/transfers/" + failed).body().path("failureReason").asString())
                .isEqualTo("FRAUD_TIMEOUT");
        assertThat(balance(ana)).isEqualTo(10_000);
        assertThat(balance(bia)).isZero();

        SystemHarness.startFraud();
        String ok = transfer(ana, key, 1_000);
        awaitStatus(ok, "COMPLETED", 60);
        awaitBalance(ana, 9_000);
        awaitBalance(bia, 1_000);
    }

    @Test
    void paidChargeSendsSignedWebhook() throws Exception {
        BlockingQueue<String[]> received = new LinkedBlockingQueue<>(); // {X-Event-Type, X-Signature, body}
        HttpServer stub = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        stub.createContext("/hook", ex -> {
            received.add(new String[] {ex.getRequestHeaders().getFirst("X-Event-Type"),
                    ex.getRequestHeaders().getFirst("X-Signature"),
                    new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)});
            ex.sendResponseHeaders(200, -1);
            ex.close();
        });
        stub.start();
        try {
            String payer = person("Ana Souza");
            String merchant = createMerchant("Loja Central");
            fund(payer, 50_000);

            Http cfg = notifications().put("/merchants/" + merchant + "/webhook",
                    Map.of("url", "http://127.0.0.1:" + stub.getAddress().getPort() + "/hook"));
            assertThat(cfg.status()).as("webhook config: %s", cfg.body()).isEqualTo(200);
            String secret = cfg.body().path("secret").asString();

            Http c = createCharge(merchant, 12_345);
            assertThat(c.status()).isEqualTo(201);
            Http paid = pay(payer, c.body().path("brCode").asString());
            assertThat(paid.status()).as("pay: %s", paid.body()).isEqualTo(202);

            String[] hit = received.poll(30, TimeUnit.SECONDS);
            assertThat(hit).as("webhook delivery").isNotNull();
            assertThat(hit[0]).isEqualTo("charge.paid");
            JsonNode body = SystemHarness.JSON.readTree(hit[2]);
            assertThat(body.path("type").asString()).isEqualTo("charge.paid");
            assertThat(body.path("data").path("chargeId").asString()).isEqualTo(c.body().path("chargeId").asString());
            assertThat(body.path("data").path("amountCents").asLong()).isEqualTo(12_345);

            // X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, t + "." + body)>
            String[] parts = hit[1].split(",");
            String t = parts[0].substring("t=".length());
            assertThat(parts[1]).isEqualTo("v1=" + hmac(secret, t + "." + hit[2]));

            awaitNotification(payer, "CHARGE_PAID");
            awaitNotification(merchant, "CHARGE_RECEIVED");
        } finally {
            stub.stop(0);
        }
    }

    // ---- helpers ----

    private static String hmac(String secret, String data) throws Exception {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
        return HexFormat.of().formatHex(mac.doFinal(data.getBytes(StandardCharsets.UTF_8)));
    }

    private String person(String name) {
        Http r = accounts().post("/accounts", Map.of("holderName", name, "cpf", MoneyPathSystemTest.cpf()));
        assertThat(r.status()).as("create account: %s", r.body()).isEqualTo(201);
        return r.body().path("accountId").asString();
    }

    private String emailKey(String accountId) {
        String email = "u" + UUID.randomUUID().toString().substring(0, 8) + "@mail.com";
        Http r = accounts().post("/accounts/" + accountId + "/pix-keys", Map.of("type", "EMAIL", "value", email));
        assertThat(r.status()).as("register key: %s", r.body()).isEqualTo(201);
        return email;
    }

    private void fund(String accountId, long cents) {
        Http r = payments().post("/deposits", UUID.randomUUID().toString(),
                Map.of("accountId", accountId, "amountCents", cents));
        assertThat(r.status()).as("deposit: %s", r.body()).isEqualTo(202);
        awaitStatus(r.body().path("transferId").asString(), "COMPLETED", 30);
    }

    private String transfer(String payer, String pixKey, long cents) {
        Http r = payments().post("/transfers", UUID.randomUUID().toString(),
                Map.of("payerAccountId", payer, "pixKey", pixKey, "amountCents", cents));
        assertThat(r.status()).as("transfer: %s", r.body()).isEqualTo(202);
        return r.body().path("transferId").asString();
    }

    private void awaitStatus(String transferId, String expected, int seconds) {
        await().atMost(Duration.ofSeconds(seconds)).pollInterval(Duration.ofMillis(200)).untilAsserted(() ->
                assertThat(payments().get("/transfers/" + transferId).body().path("status").asString())
                        .isEqualTo(expected));
    }

    private void awaitBalance(String accountId, long expected) {
        await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(200))
                .untilAsserted(() -> assertThat(balance(accountId)).isEqualTo(expected));
    }

    private static long balance(String accountId) {
        return ledger().get("/accounts/" + accountId + "/balance").body().path("balanceCents").asLong();
    }

    private void awaitNotification(String accountId, String type) {
        await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(300)).untilAsserted(() -> {
            JsonNode list = notifications().get("/accounts/" + accountId + "/notifications").body();
            boolean found = false;
            for (JsonNode n : list) found |= type.equals(n.path("type").asString());
            assertThat(found).as("notification %s in %s", type, list).isTrue();
        });
    }
}
