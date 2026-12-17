package com.pixwallet.ledger.messaging;

import com.pixwallet.ledger.posting.PostingOutcome;
import com.pixwallet.ledger.posting.PostingOutcome.Cancelled;
import com.pixwallet.ledger.posting.PostingOutcome.Posted;
import com.pixwallet.ledger.posting.PostingOutcome.Rejected;
import com.pixwallet.ledger.posting.PostingService;
import com.pixwallet.messaging.EventEnvelope;
import com.pixwallet.messaging.inbox.Inbox;
import com.pixwallet.messaging.outbox.OutboxWriter;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;

@Component
public class LedgerCommandListener {

    private static final Logger log = LoggerFactory.getLogger(LedgerCommandListener.class);

    record PostRequested(UUID sagaId, UUID debitAccountId, UUID creditAccountId, long amountCents) {}

    record CancelRequested(UUID sagaId) {}

    private final PostingService postings;
    private final OutboxWriter outbox;
    private final Inbox inbox;
    private final TransactionTemplate tx;
    private final JsonMapper mapper;

    public LedgerCommandListener(
            PostingService postings, OutboxWriter outbox, Inbox inbox, TransactionTemplate tx, JsonMapper mapper) {
        this.postings = postings;
        this.outbox = outbox;
        this.inbox = inbox;
        this.tx = tx;
        this.mapper = mapper;
    }

    @KafkaListener(topics = KafkaConfig.COMMANDS, groupId = "ledger")
    public void onCommand(String value) {
        EventEnvelope env = mapper.readValue(value, EventEnvelope.class);
        if (env.eventId() == null || env.type() == null || env.payload() == null) {
            throw new IllegalArgumentException("malformed envelope");
        }
        try {
            // one transaction: dedupe mark + ledger write + outcome event commit or roll back together
            tx.executeWithoutResult(s -> handle(env));
        } finally {
            MDC.remove("saga_id");
        }
    }

    private void handle(EventEnvelope env) {
        PostingOutcome outcome;
        switch (env.type()) {
            case "LedgerPostRequested" -> {
                var c = env.payloadAs(PostRequested.class);
                if (c.sagaId() == null || c.debitAccountId() == null || c.creditAccountId() == null) {
                    throw new IllegalArgumentException("incomplete LedgerPostRequested");
                }
                MDC.put("saga_id", c.sagaId().toString());
                if (!inbox.markProcessed("ledger", env.eventId())) {
                    log.info("duplicate command skipped eventId={}", env.eventId());
                    return;
                }
                outcome = postings.post(c.sagaId(), c.debitAccountId(), c.creditAccountId(), c.amountCents());
            }
            case "LedgerCancelRequested" -> {
                var c = env.payloadAs(CancelRequested.class);
                if (c.sagaId() == null) throw new IllegalArgumentException("incomplete LedgerCancelRequested");
                MDC.put("saga_id", c.sagaId().toString());
                if (!inbox.markProcessed("ledger", env.eventId())) {
                    log.info("duplicate command skipped eventId={}", env.eventId());
                    return;
                }
                outcome = postings.cancel(c.sagaId());
            }
            default -> throw new IllegalArgumentException("unknown command type " + env.type());
        }
        var key = outcome.sagaId().toString();
        var event = switch (outcome) {
            case Posted p -> EventEnvelope.of("LedgerPosted", key, new PostedPayload(p.sagaId(), p.postingId()));
            case Rejected r -> EventEnvelope.of("LedgerRejected", key, new RejectedPayload(r.sagaId(), r.reason()));
            case Cancelled c -> EventEnvelope.of("LedgerCancelled", key, new CancelledPayload(c.sagaId()));
        };
        outbox.enqueue(KafkaConfig.EVENTS, key, event);
        log.info("ledger outcome {} eventId={}", event.type(), event.eventId());
    }

    record PostedPayload(UUID sagaId, UUID postingId) {}

    record RejectedPayload(UUID sagaId, String reason) {}

    record CancelledPayload(UUID sagaId) {}
}
