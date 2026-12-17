package com.pixwallet.payments.idempotency;

import static org.assertj.core.api.Assertions.assertThat;

import com.pixwallet.payments.AbstractPaymentsIT;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class IdempotencyServiceIT extends AbstractPaymentsIT {

    @Autowired IdempotencyService service;
    @Autowired JdbcClient jdbc;
    @Autowired TransactionTemplate tx;
    @Autowired StringRedisTemplate redis;

    static final JsonMapper JSON = JsonMapper.builder().build();

    static String key() { return "k-" + UUID.randomUUID(); }

    JsonNode json(String s) { return JSON.readTree(s); }

    void complete(String key, int status, JsonNode body) {
        tx.executeWithoutResult(s -> service.complete(key, new StoredResponse(status, body)));
    }

    @Test @Order(1)
    void firstCallProceedsSecondReplays() {
        String k = key();
        assertThat(service.begin(k, "h1")).isInstanceOf(IdempotencyResult.Proceed.class);
        complete(k, 201, json("{\"a\":1}"));
        var r = service.begin(k, "h1");
        assertThat(r).isInstanceOf(IdempotencyResult.Replay.class);
        StoredResponse sr = ((IdempotencyResult.Replay) r).response();
        assertThat(sr.status()).isEqualTo(201);
        assertThat(sr.body()).isEqualTo(json("{\"a\":1}"));
        assertThat(redis.hasKey("idem:" + k)).isTrue();
    }

    @Test @Order(2)
    void differentBodySameKey() {
        String k = key();
        service.begin(k, "h1");
        complete(k, 201, json("{\"a\":1}"));
        assertThat(service.begin(k, "other")).isInstanceOf(IdempotencyResult.HashMismatch.class);
        redis.delete("idem:" + k); // also from the DB path
        assertThat(service.begin(k, "other")).isInstanceOf(IdempotencyResult.HashMismatch.class);
    }

    @Test @Order(3)
    void concurrentSameKeyOnlyOneProceeds() throws Exception {
        String k = key();
        int n = 20;
        ExecutorService pool = Executors.newFixedThreadPool(n);
        CountDownLatch go = new CountDownLatch(1);
        List<Future<IdempotencyResult>> fs = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            fs.add(pool.submit(() -> { go.await(); return service.begin(k, "h1"); }));
        }
        go.countDown();
        int proceed = 0, inProgress = 0;
        for (var f : fs) {
            var r = f.get();
            if (r instanceof IdempotencyResult.Proceed) proceed++;
            else if (r instanceof IdempotencyResult.InProgress) inProgress++;
        }
        pool.shutdown();
        assertThat(proceed).isEqualTo(1);
        assertThat(inProgress).isEqualTo(n - 1);
    }

    @Test @Order(4)
    void staleInProgressIsTakenOver() {
        String k = key();
        jdbc.sql("INSERT INTO idempotency_keys(key, request_hash, status, locked_at) VALUES (?, 'h1', 'IN_PROGRESS', now() - interval '1 minute')")
                .param(k).update();
        assertThat(service.begin(k, "h1")).isInstanceOf(IdempotencyResult.Proceed.class);
        // takeover refreshed the lock: a second caller now sees it in progress
        assertThat(service.begin(k, "h1")).isInstanceOf(IdempotencyResult.InProgress.class);
    }

    @Test @Order(5)
    void abandonAllowsRetry() {
        String k = key();
        service.begin(k, "h1");
        service.abandon(k);
        assertThat(service.begin(k, "h1")).isInstanceOf(IdempotencyResult.Proceed.class);
    }

    @Test @Order(6)
    void inProgressWithDifferentHashIsMismatch() {
        String k = key();
        service.begin(k, "h1");
        assertThat(service.begin(k, "h2")).isInstanceOf(IdempotencyResult.HashMismatch.class);
    }

    @Test @Order(7)
    void completeRolledBackLeavesNothingInRedis() {
        String k = key();
        service.begin(k, "h1");
        try {
            tx.executeWithoutResult(s -> {
                service.complete(k, new StoredResponse(201, json("{}")));
                s.setRollbackOnly();
            });
        } catch (RuntimeException ignored) { }
        assertThat(redis.hasKey("idem:" + k)).isFalse();
        assertThat(service.begin(k, "h1")).isInstanceOf(IdempotencyResult.InProgress.class);
    }

    @Test @Order(8)
    void requestHashIsCanonical() {
        var a = IdempotencyService.requestHash("POST", "/transfers", json("{\"x\":1,\"y\":{\"b\":2,\"a\":[1,{\"d\":1,\"c\":2}]}}"));
        var b = IdempotencyService.requestHash("POST", "/transfers", json("{ \"y\": {\"a\":[1,{\"c\":2,\"d\":1}], \"b\":2}, \"x\":1 }"));
        assertThat(a).isEqualTo(b).hasSize(64);
        assertThat(IdempotencyService.requestHash("POST", "/transfers", json("{\"x\":2}")))
                .isNotEqualTo(IdempotencyService.requestHash("POST", "/transfers", json("{\"x\":1}")));
        assertThat(IdempotencyService.requestHash("POST", "/a", json("{}")))
                .isNotEqualTo(IdempotencyService.requestHash("POST", "/b", json("{}")));
    }

    /** Runs last: pauses Redis (outage = unresponsive), always unpauses so other ITs sharing the container are safe. */
    @Test @Order(99)
    void redisDownFallsBackToDb() {
        var docker = REDIS.getDockerClient();
        docker.pauseContainerCmd(REDIS.getContainerId()).exec();
        try {
            String k = key();
            assertThat(service.begin(k, "h1")).isInstanceOf(IdempotencyResult.Proceed.class);
            complete(k, 201, json("{\"a\":1}"));
            var r = service.begin(k, "h1");
            assertThat(r).isInstanceOf(IdempotencyResult.Replay.class);
            assertThat(((IdempotencyResult.Replay) r).response().status()).isEqualTo(201);
        } finally {
            docker.unpauseContainerCmd(REDIS.getContainerId()).exec();
        }
    }
}
