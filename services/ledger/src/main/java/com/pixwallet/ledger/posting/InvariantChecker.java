package com.pixwallet.ledger.posting;

import java.util.ArrayList;
import java.util.List;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

@Component
public class InvariantChecker {

    private final JdbcClient jdbc;

    public InvariantChecker(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /** Empty list = healthy. */
    public List<String> violations() {
        var out = new ArrayList<String>();
        long sum = jdbc.sql("SELECT COALESCE(SUM(amount_cents), 0) FROM entries").query(Long.class).single();
        if (sum != 0) out.add("entries sum to " + sum);

        jdbc.sql("""
                SELECT b.account_id || ' balance=' || b.balance_cents || ' entries=' || COALESCE(e.s, 0)
                FROM balances b
                LEFT JOIN (SELECT account_id, SUM(amount_cents) s FROM entries GROUP BY account_id) e
                  ON e.account_id = b.account_id
                WHERE b.balance_cents <> COALESCE(e.s, 0)""")
                .query(String.class).list().forEach(s -> out.add("balance mismatch " + s));

        jdbc.sql("""
                SELECT p.id || ' status=' || p.status || ' entries=' || COUNT(e.id) || ' sum=' || COALESCE(SUM(e.amount_cents), 0)
                FROM postings p LEFT JOIN entries e ON e.posting_id = p.id
                GROUP BY p.id, p.status
                HAVING CASE WHEN p.status = 'POSTED'
                            THEN COUNT(e.id) <> 2 OR COALESCE(SUM(e.amount_cents), 0) <> 0
                            ELSE COUNT(e.id) <> 0 END""")
                .query(String.class).list().forEach(s -> out.add("bad posting " + s));
        return out;
    }
}
