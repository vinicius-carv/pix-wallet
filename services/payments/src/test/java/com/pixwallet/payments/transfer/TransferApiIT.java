package com.pixwallet.payments.transfer;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.okJson;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.github.tomakehurst.wiremock.http.Fault;
import com.pixwallet.messaging.EventEnvelope;
import com.pixwallet.payments.AbstractPaymentsIT;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.client.RestClient;

class TransferApiIT extends AbstractPaymentsIT {

    @Autowired JdbcClient jdbc;

    static String key() { return "k-" + UUID.randomUUID(); }

    /** A unique PIX key per test, so WireMock stubs and call counts never cross tests. */
    static String pixKey() { return "user-" + UUID.randomUUID() + "@mail.com"; }

    /** The client percent-encodes the key as a path segment ('@' -> %40); accounts decodes it back. */
    static String path(String pixKey) { return "/pix-keys/" + pixKey.replace("@", "%40"); }

    static void stubKey(String pixKey, UUID accountId) {
        ACCOUNTS.stubFor(get(urlPathEqualTo(path(pixKey)))
                .willReturn(okJson("{\"accountId\":\"" + accountId + "\",\"holderNameMasked\":\"A** S****\"}")));
    }

    /** A payer that accounts knows as a PERSON account. */
    static UUID person() {
        UUID id = UUID.randomUUID();
        stubAccount(id);
        return id;
    }

    static Map<String, Object> body(UUID payer, String pixKey, long cents) {
        return Map.of("payerAccountId", payer, "pixKey", pixKey, "amountCents", cents);
    }

    long transfersFor(UUID payer) {
        return jdbc.sql("SELECT count(*) FROM transfers WHERE payer_account_id = ?").param(payer).query(Long.class).single();
    }

    /** Commands in the outbox for a saga == its attempts, read in one snapshot (re-emits bump both together). */
    void assertCommandsMatchAttempts(UUID transferId) {
        boolean consistent = jdbc.sql("""
                SELECT (SELECT count(*) FROM outbox WHERE topic = 'ledger.commands'
                          AND envelope->>'type' = 'LedgerPostRequested'
                          AND envelope->'payload'->>'sagaId' = ?)
                     = (SELECT attempts FROM transfers WHERE id = ?::uuid)""")
                .param(transferId.toString()).param(transferId.toString()).query(Boolean.class).single();
        assertThat(consistent).isTrue();
    }

    @Test
    void createTransferEmitsPostCommand() {
        UUID payer = person(), payee = UUID.randomUUID();
        String pix = pixKey();
        stubKey(pix, payee);

        var res = post("/transfers", key(), body(payer, pix, 1234));

        assertThat(res.status()).isEqualTo(202);
        assertThat(res.body().path("status").asString()).isEqualTo("FRAUD_PENDING");
        UUID transferId = UUID.fromString(res.body().path("transferId").asString());

        var cmds = read("ledger.commands", ofType("LedgerPostRequested", transferId), 1);
        assertThat(cmds).isNotEmpty();
        var first = cmds.get(0);
        assertThat(first.key()).isEqualTo(payer.toString());
        var p = json(first).path("payload");
        assertThat(p.path("debitAccountId").asString()).isEqualTo(payer.toString());
        assertThat(p.path("creditAccountId").asString()).isEqualTo(payee.toString());
        assertThat(p.path("amountCents").asLong()).isEqualTo(1234);
        assertCommandsMatchAttempts(transferId);

        var view = httpGet("/transfers/" + transferId);
        assertThat(view.status()).isEqualTo(200);
        assertThat(view.body().path("kind").asString()).isEqualTo("TRANSFER");
        assertThat(view.body().path("amountCents").asLong()).isEqualTo(1234);
    }

    @Test
    void retriedRequestOneTransfer() {
        UUID payer = person(), payee = UUID.randomUUID();
        String pix = pixKey(), k = key();
        stubKey(pix, payee);

        List<Http> responses = new ArrayList<>();
        for (int i = 0; i < 5; i++) responses.add(post("/transfers", k, body(payer, pix, 500)));

        assertThat(responses).extracting(Http::status).containsOnly(202);
        assertThat(responses).extracting(Http::body).containsOnly(responses.get(0).body());
        assertThat(transfersFor(payer)).isEqualTo(1);
        UUID transferId = UUID.fromString(responses.get(0).body().path("transferId").asString());
        // every command keyed by this payer belongs to the one saga; none was created by the retries
        var cmds = read("ledger.commands", r -> r.key().equals(payer.toString()), 1);
        assertThat(cmds).extracting(r -> json(r).path("payload").path("sagaId").asString())
                .containsOnly(transferId.toString());
        assertCommandsMatchAttempts(transferId);
    }

    @Test
    void sameKeyDifferentBody() {
        UUID payer = person();
        String pix = pixKey(), k = key();
        stubKey(pix, UUID.randomUUID());

        assertThat(post("/transfers", k, body(payer, pix, 500)).status()).isEqualTo(202);
        var res = post("/transfers", k, body(payer, pix, 501));

        assertThat(res.status()).isEqualTo(422);
        assertThat(res.body().path("code").asString()).isEqualTo("IDEMPOTENCY_KEY_REUSED");
        assertThat(transfersFor(payer)).isEqualTo(1);
    }

    @Test
    void invalidAmounts() {
        UUID payer = person();
        String pix = pixKey(), k = key();
        stubKey(pix, UUID.randomUUID());

        for (long bad : new long[] {0, -1, 10_000_000_001L}) {
            var res = post("/transfers", k, body(payer, pix, bad));
            assertThat(res.status()).as("amount %d", bad).isEqualTo(400);
            assertThat(res.body().path("code").asString()).isEqualTo("INVALID_AMOUNT");
        }
        var ok = post("/transfers", k, body(payer, pix, 10_000_000_000L));
        assertThat(ok.status()).isEqualTo(202);
        assertThat(transfersFor(payer)).isEqualTo(1);
    }

    @Test
    void sameAccount() {
        UUID payer = person();
        String pix = pixKey(), k = key();
        stubKey(pix, payer);

        var res = post("/transfers", k, body(payer, pix, 500));

        assertThat(res.status()).isEqualTo(422);
        assertThat(res.body().path("code").asString()).isEqualTo("SAME_ACCOUNT");
        assertThat(transfersFor(payer)).isZero();
        // stored as a completed client error: the replay does not ask accounts again
        assertThat(post("/transfers", k, body(payer, pix, 500)).body().path("code").asString()).isEqualTo("SAME_ACCOUNT");
        ACCOUNTS.verify(1, getRequestedFor(urlPathEqualTo(path(pix))));
    }

    @Test
    void unknownKeyReplays404() {
        UUID payer = person();
        String pix = pixKey(), k = key();
        ACCOUNTS.stubFor(get(urlPathEqualTo(path(pix))).willReturn(aResponse().withStatus(404)
                .withHeader("Content-Type", "application/json")
                .withBody("{\"code\":\"PIX_KEY_NOT_FOUND\",\"message\":\"PIX key not found\"}")));

        var first = post("/transfers", k, body(payer, pix, 500));
        assertThat(first.status()).isEqualTo(404);
        assertThat(first.body().path("code").asString()).isEqualTo("PIX_KEY_NOT_FOUND");

        var replay = post("/transfers", k, body(payer, pix, 500));
        assertThat(replay.status()).isEqualTo(404);
        assertThat(replay.body()).isEqualTo(first.body());
        ACCOUNTS.verify(1, getRequestedFor(urlPathEqualTo(path(pix))));

        var fresh = post("/transfers", key(), body(payer, pix, 500));
        assertThat(fresh.status()).isEqualTo(404);
        ACCOUNTS.verify(2, getRequestedFor(urlPathEqualTo(path(pix))));
        assertThat(transfersFor(payer)).isZero();
    }

    @Test
    void accountsDownIs503AndRetryable() {
        UUID payer = person(), payee = UUID.randomUUID();
        String pix = pixKey(), k = key();
        ACCOUNTS.stubFor(get(urlPathEqualTo(path(pix)))
                .willReturn(aResponse().withFault(Fault.CONNECTION_RESET_BY_PEER)));

        var down = post("/transfers", k, body(payer, pix, 500));
        assertThat(down.status()).isEqualTo(503);
        assertThat(down.body().path("code").asString()).isEqualTo("ACCOUNTS_UNAVAILABLE");

        stubKey(pix, payee); // newest stub wins
        var ok = post("/transfers", k, body(payer, pix, 500));
        assertThat(ok.status()).isEqualTo(202);
        assertThat(transfersFor(payer)).isEqualTo(1);
    }

    @Test
    void accountsServerErrorIs503() {
        UUID payer = person();
        String pix = pixKey();
        ACCOUNTS.stubFor(get(urlPathEqualTo(path(pix))).willReturn(aResponse().withStatus(500)));

        var res = post("/transfers", key(), body(payer, pix, 500));
        assertThat(res.status()).isEqualTo(503);
        assertThat(res.body().path("code").asString()).isEqualTo("ACCOUNTS_UNAVAILABLE");
    }

    @Test
    void unrecognised4xxIs503AndRetryable() {
        UUID payer = person(), payee = UUID.randomUUID();
        String pix = pixKey(), k = key();
        // e.g. a wrong base URL: a route 404 with no error code says nothing about the key
        ACCOUNTS.stubFor(get(urlPathEqualTo(path(pix))).willReturn(aResponse().withStatus(404)));

        var down = post("/transfers", k, body(payer, pix, 500));
        assertThat(down.status()).isEqualTo(503);
        assertThat(down.body().path("code").asString()).isEqualTo("ACCOUNTS_UNAVAILABLE");

        stubKey(pix, payee);
        assertThat(post("/transfers", k, body(payer, pix, 500)).status()).isEqualTo(202);
        assertThat(transfersFor(payer)).isEqualTo(1);
    }

    @Test
    void missingIdempotencyKey() {
        UUID payer = person();
        String pix = pixKey();
        stubKey(pix, UUID.randomUUID());

        assertThat(post("/transfers", null, body(payer, pix, 500)).status()).isEqualTo(400);
        assertThat(post("/transfers", "bad key!", body(payer, pix, 500)).status()).isEqualTo(400);
        assertThat(post("/transfers", "x".repeat(65), body(payer, pix, 500)).status()).isEqualTo(400);
        assertThat(post("/deposits", null, Map.of("accountId", payer, "amountCents", 500)).status()).isEqualTo(400);
        assertThat(transfersFor(payer)).isZero();
    }

    @Test
    void depositEmitsCashInPost() {
        UUID account = UUID.randomUUID();
        stubAccount(account);
        var res = post("/deposits", key(), Map.of("accountId", account, "amountCents", 700));
        assertThat(res.status()).isEqualTo(202);
        UUID transferId = UUID.fromString(res.body().path("transferId").asString());

        var cmd = read("ledger.commands", ofType("LedgerPostRequested", transferId), 1).get(0);
        assertThat(cmd.key()).isEqualTo(TransferService.CASH_IN.toString());
        assertThat(json(cmd).path("payload").path("creditAccountId").asString()).isEqualTo(account.toString());
        assertThat(httpGet("/transfers/" + transferId).body().path("kind").asString()).isEqualTo("DEPOSIT");
    }

    long outboxRows() {
        return jdbc.sql("SELECT count(*) FROM outbox").query(Long.class).single();
    }

    @Test
    void depositToUnknownAccountIs404AndReplays() {
        UUID account = UUID.randomUUID();
        String k = key();
        ACCOUNTS.stubFor(get(urlPathEqualTo("/accounts/" + account)).willReturn(aResponse().withStatus(404)
                .withHeader("Content-Type", "application/json")
                .withBody("{\"code\":\"ACCOUNT_NOT_FOUND\",\"message\":\"Account not found\"}")));
        long outboxBefore = outboxRows(), transfersBefore = jdbc.sql("SELECT count(*) FROM transfers").query(Long.class).single();

        var first = post("/deposits", k, Map.of("accountId", account, "amountCents", 700));
        assertThat(first.status()).isEqualTo(404);
        assertThat(first.body().path("code").asString()).isEqualTo("ACCOUNT_NOT_FOUND");
        var replay = post("/deposits", k, Map.of("accountId", account, "amountCents", 700));
        assertThat(replay.status()).isEqualTo(404);
        assertThat(replay.body()).isEqualTo(first.body());

        ACCOUNTS.verify(1, getRequestedFor(urlPathEqualTo("/accounts/" + account)));
        assertThat(outboxRows()).isEqualTo(outboxBefore);
        assertThat(jdbc.sql("SELECT count(*) FROM transfers").query(Long.class).single()).isEqualTo(transfersBefore);
    }

    @Test
    void depositWithCodelessAccounts404Is503AndRetryable() {
        UUID account = UUID.randomUUID();
        String k = key();
        ACCOUNTS.stubFor(get(urlPathEqualTo("/accounts/" + account)).willReturn(aResponse().withStatus(404)));

        var down = post("/deposits", k, Map.of("accountId", account, "amountCents", 700));
        assertThat(down.status()).isEqualTo(503);
        assertThat(down.body().path("code").asString()).isEqualTo("ACCOUNTS_UNAVAILABLE");

        stubAccount(account);
        assertThat(post("/deposits", k, Map.of("accountId", account, "amountCents", 700)).status()).isEqualTo(202);
    }

    @Test
    void systemAccountRejected() {
        var dep = post("/deposits", key(), Map.of("accountId", TransferService.CASH_IN, "amountCents", 700));
        assertThat(dep.status()).isEqualTo(422);
        assertThat(dep.body().path("code").asString()).isEqualTo("SAME_ACCOUNT");

        String pix = pixKey();
        stubKey(pix, UUID.randomUUID());
        var tr = post("/transfers", key(), body(TransferService.CASH_IN, pix, 500));
        assertThat(tr.status()).isEqualTo(400);
    }

    @Test
    void unknownTransferIs404() {
        assertThat(httpGet("/transfers/" + UUID.randomUUID()).status()).isEqualTo(404);
    }
    @Test
    void unknownPayerIs404() {
        UUID payer = UUID.randomUUID();
        String pix = pixKey(), k = key();
        stubKey(pix, UUID.randomUUID());
        ACCOUNTS.stubFor(get(urlPathEqualTo("/accounts/" + payer)).willReturn(aResponse().withStatus(404)
                .withHeader("Content-Type", "application/json")
                .withBody("{\"code\":\"ACCOUNT_NOT_FOUND\",\"message\":\"Account not found\"}")));

        var first = post("/transfers", k, body(payer, pix, 500));
        assertThat(first.status()).isEqualTo(404);
        assertThat(first.body().path("code").asString()).isEqualTo("ACCOUNT_NOT_FOUND");
        var replay = post("/transfers", k, body(payer, pix, 500));
        assertThat(replay.status()).isEqualTo(404);
        assertThat(replay.body()).isEqualTo(first.body());
        ACCOUNTS.verify(1, getRequestedFor(urlPathEqualTo("/accounts/" + payer)));
        assertThat(transfersFor(payer)).isZero();
    }

    UUID transferId(Http res) {
        assertThat(res.status()).isEqualTo(202);
        return UUID.fromString(res.body().path("transferId").asString());
    }

    @Test
    void historyListsBothSidesNewestFirst() {
        UUID a = person(), other = person();
        String toOther = pixKey(), toA = pixKey();
        stubKey(toOther, other);
        stubKey(toA, a);

        // created_at comes from the test clock: move it so the order is defined
        UUID t1 = transferId(post("/transfers", key(), body(a, toOther, 100)));
        clock.advance(Duration.ofSeconds(1));
        UUID t2 = transferId(post("/transfers", key(), body(other, toA, 200)));
        clock.advance(Duration.ofSeconds(1));
        UUID t3 = transferId(post("/transfers", key(), body(a, toOther, 300)));

        var page = httpGet("/transfers?accountId=" + a + "&limit=2");
        assertThat(page.status()).isEqualTo(200);
        assertThat(page.body().valueStream().map(n -> n.path("transferId").asString()).toList())
                .containsExactly(t3.toString(), t2.toString());
        var item = page.body().get(1);
        assertThat(item.path("kind").asString()).isEqualTo("TRANSFER");
        assertThat(item.path("payerAccountId").asString()).isEqualTo(other.toString());
        assertThat(item.path("payeeAccountId").asString()).isEqualTo(a.toString());
        assertThat(item.path("amountCents").asLong()).isEqualTo(200);
        assertThat(item.path("terminal").asBoolean()).isFalse();
        assertThat(item.has("chargeId")).isTrue();

        var next = httpGet("/transfers?accountId=" + a + "&limit=2&before=" + t2);
        assertThat(next.body().valueStream().map(n -> n.path("transferId").asString()).toList())
                .containsExactly(t1.toString());
        // default limit (20) covers all three
        assertThat(httpGet("/transfers?accountId=" + a).body().size()).isEqualTo(3);

        for (String bad : new String[] {"limit=0", "limit=51", "limit=abc", "before=nope"}) {
            var res = httpGet("/transfers?accountId=" + a + "&" + bad);
            assertThat(res.status()).as(bad).isEqualTo(400);
            assertThat(res.body().path("code").asString()).as(bad).isEqualTo("INVALID_REQUEST");
        }
        for (String bad : new String[] {"/transfers", "/transfers?accountId=nope"}) {
            var res = httpGet(bad);
            assertThat(res.status()).as(bad).isEqualTo(400);
            assertThat(res.body().path("code").asString()).as(bad).isEqualTo("INVALID_REQUEST");
        }
    }

    @Test
    void terminalFlag() throws Exception {
        UUID payer = person(), payee = UUID.randomUUID();
        String pix = pixKey();
        stubKey(pix, payee);
        UUID id = transferId(post("/transfers", key(), body(payer, pix, 500)));

        var view = httpGet("/transfers/" + id);
        assertThat(view.body().path("status").asString()).isIn("FRAUD_PENDING", "POST_REQUESTED");
        assertThat(view.body().path("terminal").asBoolean()).isFalse();

        awaitPosted(id);
        publish(EventEnvelope.of("LedgerPosted", id.toString(), Map.of("sagaId", id, "postingId", UUID.randomUUID())));
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            var done = httpGet("/transfers/" + id).body();
            assertThat(done.path("status").asString()).isEqualTo("COMPLETED");
            assertThat(done.path("terminal").asBoolean()).isTrue();
        });
    }

    /** The web client is thin: every client mistake gets a {code, message} body, never a 500. */
    @Test
    void clientMistakesGetCodedErrors() {
        var rest = RestClient.create("http://localhost:" + port);
        record Case(int status, String code, Http res) {}
        var cases = List.of(
                new Case(400, "INVALID_REQUEST", httpGet("/transfers/not-a-uuid")),
                new Case(404, "NOT_FOUND", httpGet("/no-such-route")),
                new Case(400, "INVALID_REQUEST", post("/transfers", key(), "not json")),
                new Case(400, "INVALID_REQUEST", rest.post().uri("/transfers").header("Idempotency-Key", key())
                        .contentType(MediaType.APPLICATION_JSON).body("{bad")
                        .exchange((req, res) -> toHttp(res))),
                new Case(415, "UNSUPPORTED_MEDIA_TYPE", rest.post().uri("/transfers").header("Idempotency-Key", key())
                        .contentType(MediaType.TEXT_PLAIN).body("x").exchange((req, res) -> toHttp(res))),
                new Case(405, "METHOD_NOT_ALLOWED", rest.delete().uri("/transfers/" + UUID.randomUUID())
                        .exchange((req, res) -> toHttp(res))));
        for (var c : cases) {
            assertThat(c.res().status()).as(c.code()).isEqualTo(c.status());
            assertThat(c.res().body().path("code").asString()).as(c.code()).isEqualTo(c.code());
            assertThat(c.res().body().path("message").isString()).isTrue();
        }
    }

    static Http toHttp(org.springframework.http.client.ClientHttpResponse res) throws java.io.IOException {
        return toHttp(res.getStatusCode().value(), res.getBody().readAllBytes());
    }
}
