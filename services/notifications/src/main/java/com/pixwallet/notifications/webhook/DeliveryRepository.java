package com.pixwallet.notifications.webhook;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class DeliveryRepository {

    /** What an attempt needs: the stored body is the exact text to send and sign. */
    public record Delivery(UUID id, UUID merchantAccountId, String eventType, String body, int attempts,
                           Instant createdAt) {}

    public record DeliveryView(UUID deliveryId, String eventType, String status, int attempts, Integer lastStatusCode,
                               String lastError, Instant nextAttemptAt, Instant createdAt, Instant deliveredAt) {}

    private final JdbcClient jdbc;

    DeliveryRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /** @return true when the merchant has a webhook configured now, and a PENDING delivery was created. */
    public boolean createIfConfigured(UUID merchant, String eventType, String body) {
        return jdbc.sql("""
                INSERT INTO webhook_deliveries (id, merchant_account_id, event_type, body)
                SELECT ?, ?, ?, ? WHERE EXISTS (SELECT 1 FROM webhook_endpoints WHERE merchant_account_id = ?)""")
                .param(UUID.randomUUID()).param(merchant).param(eventType).param(body).param(merchant)
                .update() == 1;
    }

    /** Due and not yet queued; the row locks last until the caller's transaction ends. */
    public List<UUID> lockDue(int limit) {
        return jdbc.sql("""
                SELECT id FROM webhook_deliveries
                WHERE status = 'PENDING' AND NOT enqueued AND next_attempt_at <= now()
                ORDER BY next_attempt_at LIMIT ? FOR UPDATE SKIP LOCKED""")
                .param(limit).query(UUID.class).list();
    }

    public void markEnqueued(UUID id) {
        jdbc.sql("UPDATE webhook_deliveries SET enqueued = TRUE WHERE id = ?").param(id).update();
    }

    /** PENDING only, skipping rows another worker holds. */
    public Optional<Delivery> lockForAttempt(UUID id) {
        return jdbc.sql("""
                SELECT id, merchant_account_id, event_type, body, attempts, created_at FROM webhook_deliveries
                WHERE id = ? AND status = 'PENDING' FOR UPDATE SKIP LOCKED""")
                .param(id)
                .query((rs, n) -> new Delivery(rs.getObject("id", UUID.class),
                        rs.getObject("merchant_account_id", UUID.class), rs.getString("event_type"),
                        rs.getString("body"), rs.getInt("attempts"), rs.getTimestamp("created_at").toInstant()))
                .optional();
    }

    public void recordSuccess(UUID id, int status) {
        jdbc.sql("""
                UPDATE webhook_deliveries SET status = 'DELIVERED', attempts = attempts + 1, last_status_code = ?,
                    last_error = NULL, delivered_at = now(), enqueued = FALSE WHERE id = ?""")
                .param(status).param(id).update();
    }

    /** Stays PENDING and becomes due again at {@code next}. */
    public void recordFailure(UUID id, Integer status, String error, Instant next) {
        jdbc.sql("""
                UPDATE webhook_deliveries SET attempts = attempts + 1, last_status_code = ?, last_error = ?,
                    next_attempt_at = ?, enqueued = FALSE WHERE id = ?""")
                .param(status).param(error).param(Timestamp.from(next)).param(id).update();
    }

    public void markDead(UUID id, Integer status, String error) {
        jdbc.sql("""
                UPDATE webhook_deliveries SET status = 'DEAD', attempts = attempts + 1, last_status_code = ?,
                    last_error = ?, enqueued = FALSE WHERE id = ?""")
                .param(status).param(error).param(id).update();
    }

    /** The webhook was removed before the attempt: never retried. */
    public void markDiscarded(UUID id) {
        jdbc.sql("UPDATE webhook_deliveries SET status = 'DISCARDED', enqueued = FALSE WHERE id = ?")
                .param(id).update();
    }

    List<DeliveryView> list(UUID merchant, int limit) {
        return jdbc.sql("""
                SELECT id, event_type, status, attempts, last_status_code, last_error, next_attempt_at, created_at,
                    delivered_at FROM webhook_deliveries
                WHERE merchant_account_id = ? ORDER BY created_at DESC, id LIMIT ?""")
                .param(merchant).param(limit)
                .query((rs, n) -> new DeliveryView(rs.getObject("id", UUID.class), rs.getString("event_type"),
                        rs.getString("status"), rs.getInt("attempts"), (Integer) rs.getObject("last_status_code"),
                        rs.getString("last_error"), instant(rs.getTimestamp("next_attempt_at")),
                        instant(rs.getTimestamp("created_at")), instant(rs.getTimestamp("delivered_at"))))
                .list();
    }

    private static Instant instant(Timestamp t) {
        return t == null ? null : t.toInstant();
    }
}
