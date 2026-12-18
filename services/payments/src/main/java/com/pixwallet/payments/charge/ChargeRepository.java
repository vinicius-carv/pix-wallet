package com.pixwallet.payments.charge;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/** Charges. Each transition is one conditional UPDATE; false / no id means another transition won the race. */
@Repository
public class ChargeRepository {

    public record Charge(UUID id, UUID merchantAccountId, long amountCents, String description, ChargeStatus status,
                         Instant expiresAt, String brCode, UUID paidByAccountId, UUID payingTransferId,
                         long refundedCents, Instant createdAt) {

        /** Computed here so clients never decide what can be refunded. */
        public long refundableCents() {
            return status == ChargeStatus.PAID ? amountCents - refundedCents : 0;
        }
    }

    private static final String COLUMNS = "id, merchant_account_id, amount_cents, description, status, expires_at, "
            + "br_code, paid_by_account_id, paying_transfer_id, refunded_cents, created_at";

    private final JdbcClient jdbc;

    public ChargeRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    private static Charge map(ResultSet rs, int i) throws SQLException {
        return new Charge(rs.getObject(1, UUID.class), rs.getObject(2, UUID.class), rs.getLong(3), rs.getString(4),
                ChargeStatus.valueOf(rs.getString(5)), rs.getObject(6, OffsetDateTime.class).toInstant(),
                rs.getString(7), rs.getObject(8, UUID.class), rs.getObject(9, UUID.class), rs.getLong(10),
                rs.getObject(11, OffsetDateTime.class).toInstant());
    }

    private static OffsetDateTime ts(Instant i) {
        return i.atOffset(ZoneOffset.UTC);
    }

    public void insert(UUID id, UUID merchant, long amountCents, String description, String brCode,
                       Instant createdAt, Instant expiresAt) {
        jdbc.sql("INSERT INTO charges(id, merchant_account_id, amount_cents, description, status, expires_at, br_code, "
                        + "created_at) VALUES (?, ?, ?, ?, 'PENDING', ?, ?, ?)")
                .params(id, merchant, amountCents, description, ts(expiresAt), brCode, ts(createdAt)).update();
    }

    public Optional<Charge> find(UUID id) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM charges WHERE id = ?").param(id)
                .query(ChargeRepository::map).optional();
    }

    public List<Charge> byMerchant(UUID merchant, int limit) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM charges WHERE merchant_account_id = ? "
                        + "ORDER BY created_at DESC, id DESC LIMIT ?")
                .params(merchant, limit).query(ChargeRepository::map).list();
    }

    /** PENDING → PAYING, only while not expired at {@code now}. */
    public boolean markPaying(UUID id, UUID payer, UUID transferId, Instant now) {
        return jdbc.sql("UPDATE charges SET status = 'PAYING', paid_by_account_id = ?, paying_transfer_id = ?, "
                        + "version = version + 1 WHERE id = ? AND status = 'PENDING' AND expires_at > ?")
                .params(payer, transferId, id, ts(now)).update() == 1;
    }

    /** PAYING → PAID, only for the saga that holds the charge. */
    public boolean markPaid(UUID id, UUID transferId) {
        return jdbc.sql("UPDATE charges SET status = 'PAID', version = version + 1 "
                        + "WHERE id = ? AND status = 'PAYING' AND paying_transfer_id = ?")
                .params(id, transferId).update() == 1;
    }

    /** PAYING → PENDING after the holding saga failed; the charge is payable again. */
    public boolean backToPending(UUID id, UUID transferId) {
        return jdbc.sql("UPDATE charges SET status = 'PENDING', paid_by_account_id = NULL, paying_transfer_id = NULL, "
                        + "version = version + 1 WHERE id = ? AND status = 'PAYING' AND paying_transfer_id = ?")
                .params(id, transferId).update() == 1;
    }

    /**
     * PENDING → EXPIRED for up to {@code limit} charges due at {@code now}. Rows locked by an in-flight payment
     * are skipped (the payment wins or, if it loses, the next pass expires them); the outer status guard
     * re-checks after the lock.
     */
    public record Expired(UUID id, UUID merchantAccountId, long amountCents) {}

    public List<Expired> expireDue(Instant now, int limit) {
        return jdbc.sql("WITH due AS (SELECT id FROM charges WHERE status = 'PENDING' AND expires_at <= ? "
                        + "ORDER BY expires_at LIMIT ? FOR UPDATE SKIP LOCKED) "
                        + "UPDATE charges c SET status = 'EXPIRED', version = c.version + 1 FROM due "
                        + "WHERE c.id = due.id AND c.status = 'PENDING' RETURNING c.id, c.merchant_account_id, c.amount_cents")
                .params(ts(now), limit)
                .query((rs, i) -> new Expired(rs.getObject(1, UUID.class), rs.getObject(2, UUID.class), rs.getLong(3)))
                .list();
    }

    /** Row-locks the charge until the transaction ends; refunds of one charge are serialized here. */
    public Optional<Charge> lockForRefund(UUID id) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM charges WHERE id = ? FOR UPDATE").param(id)
                .query(ChargeRepository::map).optional();
    }

    /** Reserves a refund; the caller holds the row lock and checked the bound. */
    public void addRefunded(UUID id, long cents) {
        jdbc.sql("UPDATE charges SET refunded_cents = refunded_cents + ?, version = version + 1 WHERE id = ?")
                .params(cents, id).update();
    }

    /** Releases a failed refund's reservation; false (nothing changed) rather than going below zero. */
    public boolean releaseRefunded(UUID id, long cents) {
        return jdbc.sql("UPDATE charges SET refunded_cents = refunded_cents - ?, version = version + 1 "
                        + "WHERE id = ? AND refunded_cents >= ?")
                .params(cents, id, cents).update() == 1;
    }
}
