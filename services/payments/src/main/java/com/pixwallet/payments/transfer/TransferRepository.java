package com.pixwallet.payments.transfer;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class TransferRepository {

    public record Transfer(
            UUID id, String kind, UUID payerAccountId, UUID payeeAccountId, long amountCents,
            TransferStatus status, int attempts, String failureReason) {}

    private static final String COLUMNS =
            "id, kind, payer_account_id, payee_account_id, amount_cents, status, attempts, failure_reason";

    private final JdbcClient jdbc;

    public TransferRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    private static Transfer map(java.sql.ResultSet rs, int i) throws java.sql.SQLException {
        return new Transfer(rs.getObject(1, UUID.class), rs.getString(2), rs.getObject(3, UUID.class),
                rs.getObject(4, UUID.class), rs.getLong(5), TransferStatus.valueOf(rs.getString(6)),
                rs.getInt(7), rs.getString(8));
    }

    private static double secs(Duration d) {
        return d.toMillis() / 1000.0;
    }

    /** New saga in POST_REQUESTED, attempt 1; the first timeout check is due after {@code retryAfter}. */
    public void insert(UUID id, String kind, UUID payer, UUID payee, long amountCents, Duration retryAfter) {
        jdbc.sql("""
                INSERT INTO transfers(id, kind, payer_account_id, payee_account_id, amount_cents, status,
                                      attempts, next_attempt_at)
                VALUES (?, ?, ?, ?, ?, 'POST_REQUESTED', 1, now() + make_interval(secs => ?))""")
                .params(id, kind, payer, payee, amountCents, secs(retryAfter)).update();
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

    /** Due non-terminal sagas, row-locked; concurrent schedulers skip each other's rows. Needs a transaction. */
    public List<Transfer> lockDue(int limit) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM transfers "
                        + "WHERE status IN ('POST_REQUESTED', 'CANCEL_REQUESTED') AND next_attempt_at < now() "
                        + "ORDER BY next_attempt_at LIMIT ? FOR UPDATE SKIP LOCKED")
                .param(limit).query(TransferRepository::map).list();
    }

    public void reschedule(UUID id, TransferStatus status, int attempts, Duration retryAfter) {
        jdbc.sql("UPDATE transfers SET status = ?, attempts = ?, next_attempt_at = now() + make_interval(secs => ?), "
                        + "updated_at = now(), version = version + 1 WHERE id = ?")
                .params(status.name(), attempts, secs(retryAfter), id).update();
    }
}
