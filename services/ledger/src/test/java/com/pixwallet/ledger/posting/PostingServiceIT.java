package com.pixwallet.ledger.posting;

import static org.assertj.core.api.Assertions.assertThat;

import com.pixwallet.ledger.LedgerApplication;
import com.pixwallet.ledger.posting.PostingOutcome.Cancelled;
import com.pixwallet.ledger.posting.PostingOutcome.Posted;
import com.pixwallet.ledger.posting.PostingOutcome.Rejected;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.Callable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.postgresql.PostgreSQLContainer;

@SpringBootTest(classes = LedgerApplication.class)
class PostingServiceIT {

    // Singleton container: started once per JVM, reaped by Ryuk.
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:17");

    static {
        POSTGRES.start();
    }

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        r.add("spring.datasource.username", POSTGRES::getUsername);
        r.add("spring.datasource.password", POSTGRES::getPassword);
    }

    static final UUID CASH_IN = PostingService.CASH_IN;

    @Autowired PostingService service;
    @Autowired InvariantChecker invariants;
    @Autowired JdbcClient jdbc;

    @AfterEach
    void invariantsHold() {
        assertThat(invariants.violations()).isEmpty();
    }

    private UUID fund(long cents) {
        UUID a = UUID.randomUUID();
        assertThat(service.post(UUID.randomUUID(), CASH_IN, a, cents)).isInstanceOf(Posted.class);
        return a;
    }

    private long entries(UUID sagaId) {
        return jdbc.sql("SELECT count(*) FROM entries e JOIN postings p ON p.id = e.posting_id WHERE p.saga_id = ?")
                .param(sagaId).query(Long.class).single();
    }

    /** Runs all tasks on real threads released at once by a start gate. */
    private <T> List<T> race(List<Callable<T>> tasks) throws Exception {
        var pool = Executors.newFixedThreadPool(tasks.size());
        try {
            var ready = new CountDownLatch(tasks.size());
            var gate = new CountDownLatch(1);
            List<Future<T>> futures = new ArrayList<>();
            for (var t : tasks) {
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    gate.await();
                    return t.call();
                }));
            }
            ready.await();
            gate.countDown();
            List<T> results = new ArrayList<>();
            for (var f : futures) results.add(f.get(30, TimeUnit.SECONDS));
            return results;
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void depositFromCashInCreditsAccount() {
        long cashBefore = service.balance(CASH_IN);
        UUID a = UUID.randomUUID();
        var out = service.post(UUID.randomUUID(), CASH_IN, a, 10_000);
        assertThat(out).isInstanceOf(Posted.class);
        assertThat(service.balance(a)).isEqualTo(10_000);
        assertThat(service.balance(CASH_IN)).isEqualTo(cashBefore - 10_000);
    }

    @Test
    void insufficientFundsRejected() {
        UUID a = UUID.randomUUID(), b = UUID.randomUUID();
        UUID saga = UUID.randomUUID();
        assertThat(service.post(saga, b, a, 1)).isEqualTo(new Rejected(saga, "INSUFFICIENT_FUNDS"));
        assertThat(service.balance(b)).isZero();
    }

    @Test
    void sameSagaTwiceIsOnePosting() {
        UUID a = fund(1_000), b = UUID.randomUUID();
        UUID saga = UUID.randomUUID();
        var first = service.post(saga, a, b, 400);
        var second = service.post(saga, a, b, 400);
        assertThat(first).isInstanceOf(Posted.class).isEqualTo(second);
        assertThat(entries(saga)).isEqualTo(2);
        assertThat(service.balance(a)).isEqualTo(600);
        assertThat(service.balance(b)).isEqualTo(400);
    }

    @Test
    void hundredConcurrentPostingsOneAccount() throws Exception {
        UUID a = fund(3_700), b = UUID.randomUUID();
        List<Callable<PostingOutcome>> tasks = new ArrayList<>();
        for (int i = 0; i < 100; i++) tasks.add(() -> service.post(UUID.randomUUID(), a, b, 100));
        var results = race(tasks);
        assertThat(results.stream().filter(Posted.class::isInstance)).hasSize(37);
        assertThat(results.stream().filter(Rejected.class::isInstance)).hasSize(63);
        assertThat(service.balance(a)).isZero();
        assertThat(service.balance(b)).isEqualTo(3_700);
    }

    @Test
    void crossTransfersDoNotDeadlock() throws Exception {
        UUID a = fund(100_000), b = fund(100_000);
        List<Callable<PostingOutcome>> tasks = new ArrayList<>();
        for (int i = 0; i < 50; i++) {
            tasks.add(() -> service.post(UUID.randomUUID(), a, b, 100));
            tasks.add(() -> service.post(UUID.randomUUID(), b, a, 100));
        }
        assertThat(race(tasks)).allMatch(Posted.class::isInstance);
        assertThat(service.balance(a) + service.balance(b)).isEqualTo(200_000);
    }

    @Test
    void crossTransfersBetweenNewAccountsDoNotDeadlock() throws Exception {
        for (int i = 0; i < 50; i++) {
            UUID x = UUID.randomUUID(), y = UUID.randomUUID();
            UUID s1 = UUID.randomUUID(), s2 = UUID.randomUUID();
            var r = race(List.<Callable<PostingOutcome>>of(
                    () -> service.post(s1, x, y, 100), () -> service.post(s2, y, x, 100)));
            assertThat(r).containsExactly(
                    new Rejected(s1, "INSUFFICIENT_FUNDS"), new Rejected(s2, "INSUFFICIENT_FUNDS"));
        }
    }

    @Test
    void cancelBeforePostWins() {
        UUID a = fund(1_000), b = UUID.randomUUID(), saga = UUID.randomUUID();
        assertThat(service.cancel(saga)).isEqualTo(new Cancelled(saga));
        assertThat(service.post(saga, a, b, 100)).isEqualTo(new Cancelled(saga));
        assertThat(entries(saga)).isZero();
        assertThat(service.balance(a)).isEqualTo(1_000);
    }

    @Test
    void postBeforeCancelWins() {
        UUID a = fund(1_000), b = UUID.randomUUID(), saga = UUID.randomUUID();
        var posted = service.post(saga, a, b, 100);
        assertThat(posted).isInstanceOf(Posted.class);
        assertThat(service.cancel(saga)).isEqualTo(posted);
    }

    @Test
    void concurrentPostAndCancelSingleOutcome() throws Exception {
        UUID a = fund(100_000), b = UUID.randomUUID();
        for (int i = 0; i < 50; i++) {
            UUID saga = UUID.randomUUID();
            List<Callable<PostingOutcome>> tasks =
                    List.of(() -> service.post(saga, a, b, 100), () -> service.cancel(saga));
            var r = race(tasks);
            assertThat(r.get(0)).isEqualTo(r.get(1));
            assertThat(entries(saga)).isEqualTo(r.get(0) instanceof Posted ? 2 : 0);
        }
    }
}
