package com.pixwallet.ledger.api;

import com.pixwallet.ledger.posting.PostingService;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
class LedgerController {

    record Balance(UUID accountId, long balanceCents) {}

    record Entry(long entryId, UUID postingId, long amountCents, Instant createdAt) {}

    private final PostingService postings;
    private final JdbcClient jdbc;

    LedgerController(PostingService postings, JdbcClient jdbc) {
        this.postings = postings;
        this.jdbc = jdbc;
    }

    @GetMapping("/accounts/{id}/balance")
    Balance balance(@PathVariable UUID id) {
        return new Balance(id, postings.balance(id));
    }

    @GetMapping("/accounts/{id}/entries")
    List<Entry> entries(
            @PathVariable UUID id,
            @RequestParam(defaultValue = "50") int limit,
            @RequestParam(required = false) Long before) {
        int n = Math.max(1, Math.min(limit, 200));
        return jdbc.sql("SELECT e.id, e.posting_id, e.amount_cents, p.created_at FROM entries e "
                        + "JOIN postings p ON p.id = e.posting_id "
                        + "WHERE e.account_id = ? AND (?::bigint IS NULL OR e.id < ?) ORDER BY e.id DESC LIMIT ?")
                .params(id, before, before, n)
                .query((rs, i) -> new Entry(
                        rs.getLong(1), rs.getObject(2, UUID.class), rs.getLong(3), rs.getTimestamp(4).toInstant()))
                .list();
    }
}
