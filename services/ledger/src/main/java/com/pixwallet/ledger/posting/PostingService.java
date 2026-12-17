package com.pixwallet.ledger.posting;

import com.pixwallet.ledger.posting.PostingOutcome.Cancelled;
import com.pixwallet.ledger.posting.PostingOutcome.Posted;
import com.pixwallet.ledger.posting.PostingOutcome.Rejected;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class PostingService {

    public static final UUID CASH_IN = UUID.fromString("00000000-0000-0000-0000-000000000001");

    private final JdbcClient jdbc;

    public PostingService(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Idempotent per sagaId. Balance rows are always locked in account_id order, so concurrent
     * transfers in opposite directions cannot deadlock.
     */
    @Transactional
    public PostingOutcome post(UUID sagaId, UUID debit, UUID credit, long amountCents) {
        if (amountCents <= 0 || debit.equals(credit)) {
            throw new IllegalArgumentException("amount must be > 0 and accounts must differ");
        }
        var existing = find(sagaId);
        if (existing != null) return existing;

        // same order as Postgres uuid sort (unsigned bytes == hex string; UUID.compareTo is signed)
        for (UUID id : debit.toString().compareTo(credit.toString()) < 0 ? new UUID[] {debit, credit} : new UUID[] {credit, debit}) {
            jdbc.sql("INSERT INTO balances (account_id, allow_negative) VALUES (?, ?) ON CONFLICT DO NOTHING")
                    .params(id, CASH_IN.equals(id))
                    .update();
        }
        var locked = jdbc.sql("SELECT account_id, balance_cents, allow_negative FROM balances "
                        + "WHERE account_id IN (?, ?) ORDER BY account_id FOR UPDATE")
                .params(debit, credit)
                .query((rs, n) -> new Locked(rs.getObject(1, UUID.class), rs.getLong(2), rs.getBoolean(3)))
                .list();
        var d = locked.stream().filter(l -> l.id().equals(debit)).findFirst().orElseThrow();

        UUID postingId = UUID.randomUUID();
        boolean rejected = !d.allowNegative() && d.balance() - amountCents < 0;
        int inserted = jdbc.sql("INSERT INTO postings (id, saga_id, status, reason) VALUES (?, ?, ?, ?) "
                        + "ON CONFLICT (saga_id) DO NOTHING")
                .params(postingId, sagaId, rejected ? "REJECTED" : "POSTED", rejected ? "INSUFFICIENT_FUNDS" : null)
                .update();
        if (inserted == 0) return find(sagaId); // lost a race with cancel (or a duplicate): its row wins
        if (rejected) return new Rejected(sagaId, "INSUFFICIENT_FUNDS");

        entry(postingId, debit, -amountCents);
        entry(postingId, credit, amountCents);
        return new Posted(sagaId, postingId);
    }

    /** Idempotent: a posting that already exists keeps its outcome; otherwise the saga is tombstoned. */
    @Transactional
    public PostingOutcome cancel(UUID sagaId) {
        jdbc.sql("INSERT INTO postings (id, saga_id, status) VALUES (?, ?, 'CANCELLED') ON CONFLICT (saga_id) DO NOTHING")
                .params(UUID.randomUUID(), sagaId)
                .update();
        return find(sagaId);
    }

    @Transactional(readOnly = true)
    public long balance(UUID accountId) {
        return jdbc.sql("SELECT balance_cents FROM balances WHERE account_id = ?")
                .param(accountId)
                .query(Long.class)
                .optional()
                .orElse(0L);
    }

    private void entry(UUID postingId, UUID account, long amount) {
        jdbc.sql("INSERT INTO entries (posting_id, account_id, amount_cents) VALUES (?, ?, ?)")
                .params(postingId, account, amount)
                .update();
        jdbc.sql("UPDATE balances SET balance_cents = balance_cents + ?, version = version + 1 WHERE account_id = ?")
                .params(amount, account)
                .update();
    }

    private PostingOutcome find(UUID sagaId) {
        return jdbc.sql("SELECT id, status, reason FROM postings WHERE saga_id = ?")
                .param(sagaId)
                .query((rs, n) -> switch (rs.getString("status")) {
                    case "POSTED" -> (PostingOutcome) new Posted(sagaId, rs.getObject("id", UUID.class));
                    case "REJECTED" -> new Rejected(sagaId, rs.getString("reason"));
                    default -> new Cancelled(sagaId);
                })
                .optional()
                .orElse(null);
    }

    private record Locked(UUID id, long balance, boolean allowNegative) {}
}
