package com.pixwallet.payments.charge;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.pixwallet.messaging.EventEnvelope;
import com.pixwallet.payments.AbstractPaymentsIT;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.client.RestClient;

class ChargeApiIT extends AbstractPaymentsIT {

    /** 20:30 in Sao Paulo (UTC-3). */
    static final Instant NIGHT = Instant.parse("2026-12-17T23:30:00Z");

    @Autowired JdbcClient jdbc;

    static String key() { return "k-" + UUID.randomUUID(); }

    static UUID merchant() {
        UUID id = UUID.randomUUID();
        stubAccount(id, "MERCHANT", "Padaria Pão Bom");
        return id;
    }

    static UUID person() {
        UUID id = UUID.randomUUID();
        stubAccount(id);
        return id;
    }

    JsonCharge create(UUID merchant, long cents) {
        var res = post("/charges", key(), Map.of("merchantAccountId", merchant, "amountCents", cents,
                "description", "Pão de queijo"));
        assertThat(res.status()).as(String.valueOf(res.body())).isEqualTo(201);
        return new JsonCharge(UUID.fromString(res.body().path("chargeId").asString()), res.body().path("brCode").asString());
    }

    record JsonCharge(UUID id, String brCode) {}

    Http pay(String key, UUID payer, String brCode) {
        return post("/charge-payments", key, Map.of("payerAccountId", payer, "brCode", brCode));
    }

    String chargeStatus(UUID id) {
        return httpGet("/charges/" + id).body().path("status").asString();
    }

    long outboxEvents(String type, UUID chargeId) {
        return jdbc.sql("SELECT count(*) FROM outbox WHERE topic = 'payments.events' AND envelope->>'type' = ? "
                        + "AND envelope->'payload'->>'chargeId' = ?")
                .param(type).param(chargeId.toString()).query(Long.class).single();
    }

    @Test
    void createAndGet() {
        UUID merchant = merchant();
        var res = post("/charges", key(), Map.of("merchantAccountId", merchant, "amountCents", 1250,
                "description", "Pão de queijo"));
        assertThat(res.status()).isEqualTo(201);
        var c = res.body();
        UUID id = UUID.fromString(c.path("chargeId").asString());
        assertThat(c.path("status").asString()).isEqualTo("PENDING");
        assertThat(c.path("merchantAccountId").asString()).isEqualTo(merchant.toString());
        assertThat(c.path("amountCents").asLong()).isEqualTo(1250);
        assertThat(c.path("description").asString()).isEqualTo("Pão de queijo");
        assertThat(Instant.parse(c.path("expiresAt").asString())).isEqualTo(DAYTIME.plus(Duration.ofMinutes(60)));
        assertThat(c.path("refundedCents").asLong()).isZero();
        assertThat(c.path("refundableCents").asLong()).isZero();
        assertThat(c.has("paidByAccountId")).isTrue();
        var parsed = BrCode.parse(c.path("brCode").asString());
        assertThat(parsed.chargeId()).isEqualTo(id);
        assertThat(parsed.amountCents()).isEqualTo(1250);

        assertThat(httpGet("/charges/" + id).body()).isEqualTo(c);

        var png = RestClient.create("http://localhost:" + port).get().uri("/charges/" + id + "/qr.png")
                .exchange((req, r) -> Map.entry(r.getStatusCode().value() + " " + r.getHeaders().getContentType(),
                        r.getBody().readAllBytes()));
        assertThat(png.getKey()).isEqualTo("200 image/png");
        assertThat(png.getValue()).startsWith((byte) 0x89, (byte) 'P', (byte) 'N', (byte) 'G');

        var list = httpGet("/charges?merchantAccountId=" + merchant);
        assertThat(list.status()).isEqualTo(200);
        assertThat(list.body().valueStream().map(n -> n.path("chargeId").asString()).toList())
                .containsExactly(id.toString());

        var missing = httpGet("/charges/" + UUID.randomUUID());
        assertThat(missing.status()).isEqualTo(404);
        assertThat(missing.body().path("code").asString()).isEqualTo("CHARGE_NOT_FOUND");
        assertThat(httpGet("/charges/not-a-uuid").status()).isEqualTo(400);
        assertThat(httpGet("/charges").status()).isEqualTo(400);
    }

    @Test
    void createValidation() {
        UUID merchant = merchant();
        var notMerchant = post("/charges", key(), Map.of("merchantAccountId", person(), "amountCents", 100));
        assertThat(notMerchant.status()).isEqualTo(422);
        assertThat(notMerchant.body().path("code").asString()).isEqualTo("NOT_A_MERCHANT");

        for (Object bad : new Object[] {0, 1441, "abc", 1.5}) {
            var res = post("/charges", key(), Map.of("merchantAccountId", merchant, "amountCents", 100,
                    "expiresInMinutes", bad));
            assertThat(res.status()).as(String.valueOf(bad)).isEqualTo(400);
            assertThat(res.body().path("code").asString()).as(String.valueOf(bad)).isEqualTo("INVALID_EXPIRY");
        }
        for (Object bad : new Object[] {"x".repeat(73), "a\nb", 5}) {
            var res = post("/charges", key(), Map.of("merchantAccountId", merchant, "amountCents", 100,
                    "description", bad));
            assertThat(res.status()).isEqualTo(400);
            assertThat(res.body().path("code").asString()).isEqualTo("INVALID_DESCRIPTION");
        }
        for (Object bad : new Object[] {0, -1, "100", 1.5}) {
            var res = post("/charges", key(), Map.of("merchantAccountId", merchant, "amountCents", bad));
            assertThat(res.status()).isEqualTo(400);
            assertThat(res.body().path("code").asString()).isEqualTo("INVALID_AMOUNT");
        }
        var badMerchant = post("/charges", key(), Map.of("merchantAccountId", "nope", "amountCents", 100));
        assertThat(badMerchant.status()).isEqualTo(400);
        assertThat(badMerchant.body().path("code").asString()).isEqualTo("INVALID_REQUEST");
        assertThat(post("/charges", null, Map.of("merchantAccountId", merchant, "amountCents", 100)).status())
                .isEqualTo(400);

        // 72 chars and the edge expiries are accepted; null description and expiry mean "absent"
        var body = new HashMap<String, Object>(Map.of("merchantAccountId", merchant, "amountCents", 100,
                "description", "y".repeat(72), "expiresInMinutes", 1440));
        assertThat(post("/charges", key(), body).status()).isEqualTo(201);
        body.put("description", null);
        body.put("expiresInMinutes", null);
        var defaults = post("/charges", key(), body);
        assertThat(defaults.status()).isEqualTo(201);
        assertThat(Instant.parse(defaults.body().path("expiresAt").asString()))
                .isEqualTo(DAYTIME.plus(Duration.ofMinutes(60)));
        assertThat(post("/charges", key(), Map.of("merchantAccountId", merchant, "amountCents", 100,
                "expiresInMinutes", 1)).status()).isEqualTo(201);
    }

    @Test
    void payCompletes() throws Exception {
        UUID merchant = merchant(), payer = person();
        var charge = create(merchant, 4_200);

        var res = pay(key(), payer, charge.brCode());
        assertThat(res.status()).isEqualTo(202);
        assertThat(res.body().path("chargeId").asString()).isEqualTo(charge.id().toString());
        UUID transferId = UUID.fromString(res.body().path("transferId").asString());
        assertThat(chargeStatus(charge.id())).isEqualTo("PAYING");
        var transfer = httpGet("/transfers/" + transferId).body();
        assertThat(transfer.path("kind").asString()).isEqualTo("CHARGE_PAYMENT");
        assertThat(transfer.path("chargeId").asString()).isEqualTo(charge.id().toString());
        assertThat(transfer.path("payeeAccountId").asString()).isEqualTo(merchant.toString());

        awaitPosted(transferId);
        publish(EventEnvelope.of("LedgerPosted", transferId.toString(),
                Map.of("sagaId", transferId, "postingId", UUID.randomUUID())));
        await().atMost(Duration.ofSeconds(15)).until(() -> chargeStatus(charge.id()).equals("PAID"));
        var paid = httpGet("/charges/" + charge.id()).body();
        assertThat(paid.path("paidByAccountId").asString()).isEqualTo(payer.toString());
        assertThat(paid.path("refundableCents").asLong()).isEqualTo(4_200);
        assertThat(outboxEvents("ChargePaid", charge.id())).isEqualTo(1);
        var completed = read("payments.events", ofType("TransferCompleted", transferId), 1);
        assertThat(completed).hasSize(1);
        assertThat(json(completed.get(0)).path("payload").path("kind").asString()).isEqualTo("CHARGE_PAYMENT");
        assertThat(json(completed.get(0)).path("payload").path("chargeId").asString()).isEqualTo(charge.id().toString());
        var chargePaid = read("payments.events", r -> json(r).path("type").asString().equals("ChargePaid")
                && r.key().equals(charge.id().toString()), 1);
        assertThat(chargePaid).hasSize(1);
        assertThat(json(chargePaid.get(0)).path("payload").path("payerAccountId").asString()).isEqualTo(payer.toString());

        // a paid charge is not payable again
        var again = pay(key(), person(), charge.brCode());
        assertThat(again.status()).isEqualTo(409);
        assertThat(again.body().path("code").asString()).isEqualTo("CHARGE_NOT_PAYABLE");
    }

    @Test
    void failedPaymentReturnsToPending() throws Exception {
        clock.set(NIGHT);
        UUID merchant = merchant(), payer = person();
        var charge = create(merchant, 30_000);

        var res = pay(key(), payer, charge.brCode());
        assertThat(res.status()).isEqualTo(202);
        UUID transferId = UUID.fromString(res.body().path("transferId").asString());
        assertThat(jdbc.sql("SELECT reserved_cents FROM night_limit_usage WHERE account_id = ?").param(payer)
                .query(Long.class).single()).isEqualTo(30_000);

        awaitPosted(transferId);
        publish(EventEnvelope.of("LedgerRejected", transferId.toString(),
                Map.of("sagaId", transferId, "reason", "INSUFFICIENT_FUNDS")));
        await().atMost(Duration.ofSeconds(15)).until(() -> chargeStatus(charge.id()).equals("PENDING"));
        assertThat(jdbc.sql("SELECT reserved_cents FROM night_limit_usage WHERE account_id = ?").param(payer)
                .query(Long.class).single()).isZero();
        var failed = read("payments.events", ofType("TransferFailed", transferId), 1);
        assertThat(json(failed.get(0)).path("payload").path("chargeId").asString()).isEqualTo(charge.id().toString());
        assertThat(httpGet("/charges/" + charge.id()).body().path("paidByAccountId").isNull()).isTrue();

        assertThat(pay(key(), person(), charge.brCode()).status()).isEqualTo(202);
        assertThat(chargeStatus(charge.id())).isEqualTo("PAYING");
    }

    @Test
    void nightLimitRefusalLeavesChargePending() {
        clock.set(NIGHT);
        var charge = create(merchant(), 100_001);
        String k = key();
        UUID payer = person();
        var res = pay(k, payer, charge.brCode());
        assertThat(res.status()).isEqualTo(422);
        assertThat(res.body().path("code").asString()).isEqualTo("NIGHT_LIMIT_EXCEEDED");
        assertThat(chargeStatus(charge.id())).isEqualTo("PENDING");
        assertThat(pay(k, payer, charge.brCode()).body()).isEqualTo(res.body());
        // a merchant payer has no night limit
        UUID merchantPayer = UUID.randomUUID();
        stubAccount(merchantPayer, "MERCHANT");
        assertThat(pay(key(), merchantPayer, charge.brCode()).status()).isEqualTo(202);
    }

    @Test
    void badBrCodes() {
        var charge = create(merchant(), 1_000);
        String k = key();
        UUID payer = person();
        String code = charge.brCode();
        int i = code.indexOf("10.00"); // one amount digit changed, CRC left as is
        String tampered = code.substring(0, i) + "9" + code.substring(i + 1);
        String otherAmount = BrCode.encode(charge.id(), 999, "Padaria Pao Bom", "Sao Paulo");

        for (String bad : new String[] {tampered, otherAmount, "", "not a code"}) {
            var res = pay(k, payer, bad);
            assertThat(res.status()).as(bad).isEqualTo(400);
            assertThat(res.body().path("code").asString()).as(bad).isEqualTo("INVALID_BR_CODE");
        }
        var nonString = post("/charge-payments", k, Map.of("payerAccountId", payer, "brCode", 5));
        assertThat(nonString.body().path("code").asString()).isEqualTo("INVALID_BR_CODE");
        // nothing was stored for the key: the corrected request is accepted
        assertThat(pay(k, payer, code).status()).isEqualTo(202);

        var unknown = pay(key(), payer, BrCode.encode(UUID.randomUUID(), 1_000, "X", "Y"));
        assertThat(unknown.status()).isEqualTo(404);
        assertThat(unknown.body().path("code").asString()).isEqualTo("CHARGE_NOT_FOUND");
        var badPayer = post("/charge-payments", key(), Map.of("payerAccountId", "nope", "brCode", code));
        assertThat(badPayer.status()).isEqualTo(400);
        assertThat(badPayer.body().path("code").asString()).isEqualTo("INVALID_REQUEST");
    }

    @Test
    void selfPayment() {
        UUID merchant = merchant();
        var charge = create(merchant, 1_000);
        var res = pay(key(), merchant, charge.brCode());
        assertThat(res.status()).isEqualTo(422);
        assertThat(res.body().path("code").asString()).isEqualTo("SAME_ACCOUNT");
        assertThat(chargeStatus(charge.id())).isEqualTo("PENDING");

        var unknownPayer = UUID.randomUUID();
        ACCOUNTS.stubFor(com.github.tomakehurst.wiremock.client.WireMock.get(
                        com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo("/accounts/" + unknownPayer))
                .willReturn(com.github.tomakehurst.wiremock.client.WireMock.jsonResponse(
                        "{\"code\":\"ACCOUNT_NOT_FOUND\",\"message\":\"x\"}", 404)));
        var notFound = pay(key(), unknownPayer, charge.brCode());
        assertThat(notFound.status()).isEqualTo(404);
        assertThat(notFound.body().path("code").asString()).isEqualTo("ACCOUNT_NOT_FOUND");
    }

    @Test
    void paidAfterExpiryTimeBeforeJob() {
        var charge = create(merchant(), 1_000);
        clock.advance(Duration.ofMinutes(60)); // exactly expiresAt: no longer payable, job has not run
        var res = pay(key(), person(), charge.brCode());
        assertThat(res.status()).isEqualTo(409);
        assertThat(res.body().path("code").asString()).isEqualTo("CHARGE_NOT_PAYABLE");
        assertThat(chargeStatus(charge.id())).isEqualTo("PENDING");
    }
}
