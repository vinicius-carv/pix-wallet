package com.pixwallet.payments.idempotency;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.HexFormat;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Idempotency store. The database decides every race; Redis is only a read-through cache of COMPLETED
 * responses, and any Redis failure falls back to the database.
 */
@Service
public class IdempotencyService {

    private static final Logger log = LoggerFactory.getLogger(IdempotencyService.class);
    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final Duration REDIS_TTL = Duration.ofHours(24);
    private static final long WARN_EVERY_MS = 30_000;

    private final JdbcClient jdbc;
    private final StringRedisTemplate redis;
    private final double staleAfterSeconds;
    private final AtomicLong lastWarn = new AtomicLong();

    public IdempotencyService(JdbcClient jdbc, StringRedisTemplate redis,
                              @Value("${idempotency.stale-after:30s}") Duration staleAfter) {
        this.jdbc = jdbc;
        this.redis = redis;
        this.staleAfterSeconds = staleAfter.toMillis() / 1000.0;
    }

    /** SHA-256 hex of method + path + canonical JSON (object keys sorted recursively, no whitespace). */
    public static String requestHash(String method, String path, JsonNode body) {
        StringBuilder sb = new StringBuilder(method).append('\n').append(path).append('\n');
        canonical(body, sb);
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(sb.toString().getBytes(StandardCharsets.UTF_8)));
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static void canonical(JsonNode n, StringBuilder sb) {
        if (n == null || n.isMissingNode()) {
            sb.append("null");
        } else if (n.isObject()) {
            var sorted = new TreeMap<String, JsonNode>();
            n.properties().forEach(e -> sorted.put(e.getKey(), e.getValue()));
            sb.append('{');
            boolean first = true;
            for (var e : sorted.entrySet()) {
                if (!first) sb.append(',');
                first = false;
                sb.append(JSON.writeValueAsString(e.getKey())).append(':');
                canonical(e.getValue(), sb);
            }
            sb.append('}');
        } else if (n.isArray()) {
            sb.append('[');
            for (int i = 0; i < n.size(); i++) {
                if (i > 0) sb.append(',');
                canonical(n.get(i), sb);
            }
            sb.append(']');
        } else {
            sb.append(n.toString());
        }
    }

    public IdempotencyResult begin(String key, String requestHash) {
        Optional<IdempotencyResult> cached = fromRedis(key, requestHash);
        if (cached.isPresent()) return cached.get();

        for (int attempt = 0; attempt < 3; attempt++) {
            int inserted = jdbc.sql("""
                    INSERT INTO idempotency_keys(key, request_hash, status, locked_at)
                    VALUES (?, ?, 'IN_PROGRESS', now()) ON CONFLICT (key) DO NOTHING""")
                    .param(key).param(requestHash).update();
            if (inserted == 1) return new IdempotencyResult.Proceed();

            var row = jdbc.sql("SELECT request_hash, status, response_status, response_body::text AS body "
                            + "FROM idempotency_keys WHERE key = ?")
                    .param(key)
                    .query((rs, i) -> new Object[]{rs.getString(1), rs.getString(2), rs.getInt(3), rs.getString(4)})
                    .optional();
            if (row.isEmpty()) continue; // abandoned between insert and select: try again

            String storedHash = (String) row.get()[0];
            if (!storedHash.equals(requestHash)) return new IdempotencyResult.HashMismatch();
            if ("COMPLETED".equals(row.get()[1])) {
                return new IdempotencyResult.Replay(
                        new StoredResponse((Integer) row.get()[2], JSON.readTree((String) row.get()[3])));
            }
            // Conditional takeover: only one caller can win the UPDATE on a stale lock.
            int taken = jdbc.sql("""
                    UPDATE idempotency_keys SET locked_at = now()
                    WHERE key = ? AND status = 'IN_PROGRESS'
                      AND locked_at < now() - make_interval(secs => ?)""")
                    .param(key).param(staleAfterSeconds).update();
            if (taken == 1) {
                log.warn("Took over stale idempotency key {}", key);
                return new IdempotencyResult.Proceed();
            }
            return new IdempotencyResult.InProgress();
        }
        return new IdempotencyResult.InProgress();
    }

    /** Must join the business transaction so the response commits atomically with the business write. */
    @Transactional(propagation = Propagation.MANDATORY)
    public void complete(String key, StoredResponse response) {
        String body = JSON.writeValueAsString(response.body());
        var hash = jdbc.sql("""
                UPDATE idempotency_keys
                SET status = 'COMPLETED', response_status = ?, response_body = ?::jsonb, completed_at = now()
                WHERE key = ? AND status = 'IN_PROGRESS' RETURNING request_hash""")
                .param(response.status()).param(body).param(key)
                .query(String.class).optional()
                .orElseThrow(() -> new IllegalStateException("No IN_PROGRESS idempotency record for key " + key));
        String cached = JSON.writeValueAsString(
                JSON.createObjectNode().put("hash", hash).put("status", response.status()).set("body", response.body()));
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override public void afterCommit() {
                try {
                    redis.opsForValue().set("idem:" + key, cached, REDIS_TTL);
                } catch (RuntimeException e) {
                    warnRedis("write", e);
                }
            }
        });
    }

    /** Releases a key whose request failed before any business write, so the client can retry. */
    public void abandon(String key) {
        jdbc.sql("DELETE FROM idempotency_keys WHERE key = ? AND status = 'IN_PROGRESS'").param(key).update();
    }

    private Optional<IdempotencyResult> fromRedis(String key, String requestHash) {
        try {
            String v = redis.opsForValue().get("idem:" + key);
            if (v == null) return Optional.empty();
            JsonNode n = JSON.readTree(v);
            if (!n.path("hash").asString().equals(requestHash)) {
                return Optional.of(new IdempotencyResult.HashMismatch());
            }
            return Optional.of(new IdempotencyResult.Replay(
                    new StoredResponse(n.path("status").asInt(), n.path("body"))));
        } catch (RuntimeException e) {
            warnRedis("read", e);
            return Optional.empty();
        }
    }

    private void warnRedis(String op, RuntimeException e) {
        long now = System.currentTimeMillis(), last = lastWarn.get();
        if (now - last >= WARN_EVERY_MS && lastWarn.compareAndSet(last, now)) {
            log.warn("Redis {} failed, falling back to database: {}", op, e.toString());
        }
    }
}
