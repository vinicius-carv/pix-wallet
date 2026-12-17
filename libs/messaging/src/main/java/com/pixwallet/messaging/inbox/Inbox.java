package com.pixwallet.messaging.inbox;

import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/** Consumer-side dedupe: call inside the same transaction as the handler's state change. */
public class Inbox {

    private final JdbcClient jdbc;

    public Inbox(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /** @return true if first time seen, false for a duplicate. */
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean markProcessed(String consumer, UUID eventId) {
        return jdbc.sql("insert into inbox (consumer, event_id) values (?, ?) on conflict do nothing")
                        .param(consumer)
                        .param(eventId)
                        .update()
                == 1;
    }
}
