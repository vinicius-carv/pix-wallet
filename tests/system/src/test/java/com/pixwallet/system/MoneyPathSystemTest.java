package com.pixwallet.system;

import static com.pixwallet.system.SystemHarness.Service.LEDGER;
import static com.pixwallet.system.SystemHarness.Service.PAYMENTS;
import static com.pixwallet.system.SystemHarness.accounts;
import static com.pixwallet.system.SystemHarness.bean;
import static com.pixwallet.system.SystemHarness.ledger;
import static com.pixwallet.system.SystemHarness.payments;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.pixwallet.ledger.posting.InvariantChecker;
import com.pixwallet.messaging.outbox.OutboxRelay;
import com.pixwallet.system.SystemHarness.Http;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.JsonNode;

/** Cross-service money path, end to end over HTTP and Kafka, including crashes and outages. */
class MoneyPathSystemTest {

    private static final Set<String> TERMINAL = Set.of("COMPLETED", "REJECTED_FUNDS", "FAILED");

    @AfterEach
    void ledgerStaysBalanced() {
        // a failed test must not leave the broker frozen, a service down or the relay paused for the next one
        SystemHarness.unpauseKafka();
        for (var s : SystemHarness.Service.values()) SystemHarness.ensureRunning(s);
        bean(PAYMENTS, OutboxRelay.class).resume();
        // test 15: double-entry invariants hold after every scenario
        assertThat(bean(LEDGER, InvariantChecker.class).violations()).isEmpty();
    }

    @Test
    void happyPath() {
        String ana = account("Ana Souza");
        String bia = account("Bia Lima");
        String key = emailKey(bia);
        fund(ana, 10_000);

        String id = accepted(transfer(ana, key, 2_500, newKey()));
        awaitStatus(id, "COMPLETED", 15);

        assertThat(balance(ana)).isEqualTo(7_500);
        assertThat(balance(bia)).isEqualTo(2_500);
    }

    /** Test 1, end to end: a client retrying in parallel with one key moves money once. */
    @Test
    void clientRetriesUnderTimeout() {
        String ana = account("Ana Souza");
        String bia = account("Bia Lima");
        String key = emailKey(bia);
        fund(ana, 10_000);

        String idem = newKey();
        List<Http> responses = parallel(5, i -> transfer(ana, key, 2_500, idem));

        assertThat(responses).allSatisfy(r -> assertThat(r.status()).isIn(202, 409));
        responses.stream().filter(r -> r.status() == 409)
                .forEach(r -> assertThat(r.body().path("code").asString()).isEqualTo("IN_PROGRESS"));
        Set<String> ids = responses.stream().filter(r -> r.status() == 202)
                .map(r -> r.body().path("transferId").asString()).collect(Collectors.toSet());
        assertThat(ids).hasSize(1);
        String id = ids.iterator().next();

        awaitStatus(id, "COMPLETED", 15);
        // a late retry replays the stored answer
        assertThat(transfer(ana, key, 2_500, idem).body().path("transferId").asString()).isEqualTo(id);
        assertThat(transferRows(ana)).isEqualTo(1);
        assertThat(debits(ana)).isEqualTo(1);
        assertThat(balance(ana)).isEqualTo(7_500);
    }

    /** Test 3, end to end: 100 concurrent transfers against 37 transfers' worth of funds. */
    @Test
    void hundredConcurrentTransfers() {
        String ana = account("Ana Souza");
        String bia = account("Bia Lima");
        String key = emailKey(bia);
        fund(ana, 3_700);

        List<String> ids = parallel(100, i -> transfer(ana, key, 100, newKey())).stream()
                .map(this::accepted).toList();

        await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(500))
                .until(() -> ids.stream().map(this::status).allMatch(TERMINAL::contains));
        Map<String, Long> byStatus = ids.stream().collect(Collectors.groupingBy(this::status, Collectors.counting()));
        assertThat(byStatus).containsExactlyInAnyOrderEntriesOf(Map.of("COMPLETED", 37L, "REJECTED_FUNDS", 63L));
        assertThat(balance(ana)).isZero();
        assertThat(balance(bia)).isEqualTo(3_700);
    }

    /** Test 7: the transfer committed with its command in the outbox, then payments died before publishing. */
    @Test
    void crashBeforePublish() {
        String ana = account("Ana Souza");
        String bia = account("Bia Lima");
        String key = emailKey(bia);
        fund(ana, 10_000);

        bean(PAYMENTS, OutboxRelay.class).pause();
        String id = accepted(transfer(ana, key, 2_500, newKey()));
        assertThat(status(id)).isEqualTo("FRAUD_PENDING"); // the fraud command is what sits in the outbox
        SystemHarness.stop(PAYMENTS);

        SystemHarness.start(PAYMENTS, "outbox.relay.enabled=true");
        awaitStatus(id, "COMPLETED", 30);
        assertThat(debits(ana)).isEqualTo(1);
        assertThat(balance(ana)).isEqualTo(7_500);
    }

    /**
     * Test 9: the broker is frozen for 30s from before the transfer is accepted. That outlasts the fraud
     * timeout (retry-after x max-attempts), so the transfer fails closed with no money moved; once the broker
     * is back the pipeline works and a new transfer completes with one debit.
     */
    @Test
    void kafkaDown30s() throws InterruptedException {
        String ana = account("Ana Souza");
        String bia = account("Bia Lima");
        String key = emailKey(bia);
        fund(ana, 10_000);

        // paused before the POST: accepting needs only Postgres (transfer row + outbox), so the saga cannot settle early
        SystemHarness.pauseKafka();
        String id;
        try {
            id = accepted(transfer(ana, key, 2_500, newKey()));
            Thread.sleep(30_000);
            // the timeout scheduler keeps ticking while the relay blocks on the dead broker
            assertThat(status(id)).isEqualTo("FAILED");
            assertThat(payments().get("/transfers/" + id).body().path("failureReason").asString())
                    .isEqualTo("FRAUD_TIMEOUT");
            assertThat(debits(ana)).isZero();
            assertThat(balance(ana)).isEqualTo(10_000);
            assertThat(balance(bia)).isZero();
        } finally {
            SystemHarness.unpauseKafka();
        }

        // nothing was lost in the outbox: the pipeline settles a new transfer exactly once
        String next = accepted(transfer(ana, key, 2_500, newKey()));
        awaitStatus(next, "COMPLETED", 60);
        assertThat(debits(ana)).isEqualTo(1);
        assertThat(balance(ana)).isEqualTo(7_500);
        assertThat(balance(bia)).isEqualTo(2_500);
        assertThat(status(id)).isEqualTo("FAILED");
    }

    /**
     * Ledger down past the saga timeout: payments never fails the saga on its own, it asks the ledger to
     * cancel. The post and the cancel share the payer's partition, so the restarted ledger sees the post
     * first; per the spec the first command wins and the cancel is answered with that outcome. Result:
     * COMPLETED, debited exactly once, never FAILED with money moved.
     */
    @Test
    void ledgerDownSettlesExactlyOnce() {
        String ana = account("Ana Souza");
        String bia = account("Bia Lima");
        String key = emailKey(bia);
        fund(ana, 10_000);

        SystemHarness.stop(LEDGER);
        String id = accepted(transfer(ana, key, 2_500, newKey()));
        awaitStatus(id, "CANCEL_REQUESTED", 15);

        SystemHarness.start(LEDGER);
        awaitStatus(id, "COMPLETED", 30);
        assertThat(debits(ana)).isEqualTo(1);
        assertThat(balance(ana)).isEqualTo(7_500);
        assertThat(balance(bia)).isEqualTo(2_500);
    }

    // ---- helpers ----

    private String account(String name) {
        Http r = accounts().post("/accounts", Map.of("holderName", name, "cpf", cpf()));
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
        Http r = payments().post("/deposits", newKey(), Map.of("accountId", accountId, "amountCents", cents));
        awaitStatus(accepted(r), "COMPLETED", 15);
    }

    private static Http transfer(String payer, String pixKey, long cents, String idempotencyKey) {
        return payments().post("/transfers", idempotencyKey,
                Map.of("payerAccountId", payer, "pixKey", pixKey, "amountCents", cents));
    }

    private String accepted(Http r) {
        assertThat(r.status()).as("expected 202, got %s", r.body()).isEqualTo(202);
        return r.body().path("transferId").asString();
    }

    private String status(String transferId) {
        JsonNode b = payments().get("/transfers/" + transferId).body();
        return b.path("status").asString();
    }

    private void awaitStatus(String transferId, String expected, int seconds) {
        await().atMost(Duration.ofSeconds(seconds)).pollInterval(Duration.ofMillis(200))
                .untilAsserted(() -> assertThat(status(transferId)).isEqualTo(expected));
    }

    private static long balance(String accountId) {
        return ledger().get("/accounts/" + accountId + "/balance").body().path("balanceCents").asLong();
    }

    /** Ledger entries that took money out of the account. */
    private static long debits(String accountId) {
        JsonNode entries = ledger().get("/accounts/" + accountId + "/entries?limit=200").body();
        long n = 0;
        for (JsonNode e : entries) if (e.path("amountCents").asLong() < 0) n++;
        return n;
    }

    /** Transfer rows in the payments database paid by this account. */
    private static long transferRows(String payer) {
        return bean(PAYMENTS, JdbcClient.class).sql("SELECT count(*) FROM transfers WHERE payer_account_id = ?")
                .param(UUID.fromString(payer)).query(Long.class).single();
    }

    private static <T> List<T> parallel(int n, Function<Integer, T> call) {
        try (var pool = Executors.newFixedThreadPool(n)) {
            var futures = IntStream.range(0, n)
                    .mapToObj(i -> CompletableFuture.supplyAsync(() -> call.apply(i), pool)).toList();
            return futures.stream().map(CompletableFuture::join).toList();
        }
    }

    private static String newKey() {
        return UUID.randomUUID().toString();
    }

    /** Random valid CPF: 9 random digits plus the two check digits. */
    static String cpf() {
        var rnd = ThreadLocalRandom.current();
        String base;
        do {
            base = String.format("%09d", rnd.nextInt(1_000_000_000));
        } while (base.chars().distinct().count() == 1);
        int d1 = checkDigit(base);
        return base + d1 + checkDigit(base + d1);
    }

    private static int checkDigit(String digits) {
        int sum = 0, weight = digits.length() + 1;
        for (char c : digits.toCharArray()) sum += (c - '0') * weight--;
        int r = sum * 10 % 11;
        return r == 10 ? 0 : r;
    }
}
