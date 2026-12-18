package com.pixwallet.payments.limit;

import java.time.LocalDate;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/** Night-limit reservations. Both methods must run inside the caller's transaction. */
@Repository
public class NightLimitRepository {

    private final JdbcClient jdbc;

    public NightLimitRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /** Reserves {@code cents} unless that would pass {@code limitCents}; the row lock serialises concurrent payers' requests. */
    public boolean reserve(UUID payer, LocalDate window, long cents, long limitCents) {
        jdbc.sql("INSERT INTO night_limit_usage(account_id, window_start, reserved_cents) VALUES (?, ?, 0) "
                        + "ON CONFLICT DO NOTHING")
                .params(payer, window).update();
        long reserved = jdbc.sql("SELECT reserved_cents FROM night_limit_usage "
                        + "WHERE account_id = ? AND window_start = ? FOR UPDATE")
                .params(payer, window).query(Long.class).single();
        if (reserved + cents > limitCents) return false;
        jdbc.sql("UPDATE night_limit_usage SET reserved_cents = reserved_cents + ?, version = version + 1 "
                        + "WHERE account_id = ? AND window_start = ?")
                .params(cents, payer, window).update();
        return true;
    }

    public void release(UUID payer, LocalDate window, long cents) {
        int rows = jdbc.sql("UPDATE night_limit_usage SET reserved_cents = reserved_cents - ?, version = version + 1 "
                        + "WHERE account_id = ? AND window_start = ?")
                .params(cents, payer, window).update();
        if (rows != 1) throw new IllegalStateException("no night-limit reservation to release");
    }
}
