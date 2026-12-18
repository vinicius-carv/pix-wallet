package com.pixwallet.payments.transfer;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class TransferRepository {

    public record Transfer(
            UUID id, String kind, UUID payerAccountId, UUID payeeAccountId, long amountCents,
            TransferStatus status, int attempts, String failureReason, UUID chargeId, LocalDate limitWindow,
            Instant createdAt) {

        /** Computed here so clients never decide which status is final. */
        public boolean terminal() {
            return switch (status) {
                case COMPLETED, REJECTED_FUNDS, REJECTED_FRAUD, FAILED -> true;
                case FRAUD_PENDING, POST_REQUESTED, CANCEL_REQUESTED -> false;
            };
        }
    }

    private static final String COLUMNS = "id, kind, payer_account_id, payee_account_id, amount_cents, status, "
            + "attempts, failure_reason, charge_id, limit_window, created_at";

    private final JdbcClient jdbc;

    public TransferRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    private static Transfer map(java.sql.ResultSet rs, int i) throws java.sql.SQLException {
        return new Transfer(rs.getObject(1, UUID.class), rs.getString(2), rs.getObject(3, UUID.class),
                rs.getObject(4, UUID.class), rs.getLong(5), TransferStatus.valueOf(rs.getString(6)),
                rs.getInt(7), rs.getString(8), rs.getObject(9, UUID.class), rs.getObject(10, LocalDate.class),
                rs.getObject(11, OffsetDateTime.class).toInstant());
    }

    private static double secs(Duration d) {
        return d.toMillis() / 1000.0;
    }

    /**
     * New saga in {@code status} (FRAUD_PENDING or POST_REQUESTED), attempt 1; the first timeout check is due after
     * {@code retryAfter}.
     * {@code limitWindow} is the night window reserved for it, or null when none was reserved.
     */
    public void insert(UUID id, String kind, UUID payer, UUID payee, long amountCents, UUID chargeId,
                       LocalDate limitWindow, Instant createdAt, TransferStatus status, Duration retryAfter) {
        // created_at is the saga's business time (injected clock); next_attempt_at stays on DB time like lockDue
        jdbc.sql("""
                INSERT INTO transfers(id, kind, payer_account_id, payee_account_id, amount_cents, charge_id,
                                      limit_window, created_at, status, attempts, next_attempt_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1, now() + make_interval(secs => ?))""")
                .params(id, kind, payer, payee, amountCents, chargeId, limitWindow,
                        createdAt.atOffset(ZoneOffset.UTC), status.name(), secs(retryAfter)).update();
    }

    /**
     * Transfers where the account is payer or payee, newest first; keyset page before {@code before}
     * (an unknown cursor yields an empty page).
     */
    public List<Transfer> history(UUID account, int limit, UUID before) {
        String cursor = before == null ? ""
                : " AND (created_at, id) < (SELECT created_at, id FROM transfers WHERE id = :before)";
        // one keyset branch per side so each uses its (account, created_at, id) index
        String side = "SELECT " + COLUMNS + " FROM transfers WHERE %s = :account" + cursor
                + " ORDER BY created_at DESC, id DESC LIMIT :limit";
        var spec = jdbc.sql("SELECT * FROM ((" + side.formatted("payer_account_id") + ") UNION ALL ("
                        + side.formatted("payee_account_id") + ")) t ORDER BY created_at DESC, id DESC LIMIT :limit")
                .param("account", account).param("limit", limit);
        if (before != null) spec = spec.param("before", before);
        return spec.query(TransferRepository::map).list();
    }

    public Optional<Transfer> find(UUID id) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM transfers WHERE id = ?").param(id).query(TransferRepository::map)
                .optional();
    }

    /**
     * Moves a non-terminal saga to a terminal status. Empty when the saga is unknown or already terminal,
     * which makes duplicate and stale ledger replies no-ops.
     */
    public Optional<Transfer> finish(UUID id, TransferStatus to, String reason) {
        return jdbc.sql("UPDATE transfers SET status = ?, failure_reason = ?, updated_at = now(), version = version + 1 "
                        + "WHERE id = ? AND status IN ('POST_REQUESTED', 'CANCEL_REQUESTED') RETURNING " + COLUMNS)
                .params(to.name(), reason, id).query(TransferRepository::map).optional();
    }

    /** FraudApproved: FRAUD_PENDING -> POST_REQUESTED with a fresh ledger attempt budget. Empty on a late or duplicate reply. */
    public Optional<Transfer> approveFraud(UUID id, Duration retryAfter) {
        return jdbc.sql("UPDATE transfers SET status = 'POST_REQUESTED', attempts = 1, "
                        + "next_attempt_at = now() + make_interval(secs => ?), updated_at = now(), version = version + 1 "
                        + "WHERE id = ? AND status = 'FRAUD_PENDING' RETURNING " + COLUMNS)
                .params(secs(retryAfter), id).query(TransferRepository::map).optional();
    }

    /** FRAUD_PENDING -> terminal (REJECTED_FRAUD or FAILED). Empty when the saga already left FRAUD_PENDING. */
    public Optional<Transfer> finishFraud(UUID id, TransferStatus to, String reason) {
        return jdbc.sql("UPDATE transfers SET status = ?, failure_reason = ?, updated_at = now(), version = version + 1 "
                        + "WHERE id = ? AND status = 'FRAUD_PENDING' RETURNING " + COLUMNS)
                .params(to.name(), reason, id).query(TransferRepository::map).optional();
    }

    /** Due non-terminal sagas, row-locked; concurrent schedulers skip each other's rows. Needs a transaction. */
    public List<Transfer> lockDue(int limit) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM transfers "
                        + "WHERE status IN ('FRAUD_PENDING', 'POST_REQUESTED', 'CANCEL_REQUESTED') AND next_attempt_at < now() "
                        + "ORDER BY next_attempt_at LIMIT ? FOR UPDATE SKIP LOCKED")
                .param(limit).query(TransferRepository::map).list();
    }

    public void reschedule(UUID id, TransferStatus status, int attempts, Duration retryAfter) {
        jdbc.sql("UPDATE transfers SET status = ?, attempts = ?, next_attempt_at = now() + make_interval(secs => ?), "
                        + "updated_at = now(), version = version + 1 WHERE id = ?")
                .params(status.name(), attempts, secs(retryAfter), id).update();
    }
}
