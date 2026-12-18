package com.pixwallet.notifications.inapp;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class NotificationRepository {

    public record Notification(UUID notificationId, String type, long amountCents, UUID transferId, UUID chargeId,
                               String reason, Instant createdAt) {}

    private final JdbcClient jdbc;

    NotificationRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    void insert(UUID accountId, String type, long amountCents, UUID transferId, UUID chargeId, String reason) {
        jdbc.sql("""
                INSERT INTO notifications (id, account_id, type, amount_cents, transfer_id, charge_id, reason)
                VALUES (?, ?, ?, ?, ?, ?, ?)""")
                .param(UUID.randomUUID()).param(accountId).param(type).param(amountCents)
                .param(transferId).param(chargeId).param(reason).update();
    }

    List<Notification> list(UUID accountId, int limit) {
        return jdbc.sql("""
                SELECT id, type, amount_cents, transfer_id, charge_id, reason, created_at FROM notifications
                WHERE account_id = ? ORDER BY created_at DESC, id LIMIT ?""")
                .param(accountId).param(limit)
                .query((rs, n) -> new Notification(rs.getObject("id", UUID.class), rs.getString("type"),
                        rs.getLong("amount_cents"), rs.getObject("transfer_id", UUID.class),
                        rs.getObject("charge_id", UUID.class), rs.getString("reason"),
                        rs.getTimestamp("created_at").toInstant()))
                .list();
    }
}
