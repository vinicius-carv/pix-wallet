package com.pixwallet.payments.charge;

import com.pixwallet.messaging.EventEnvelope;
import com.pixwallet.messaging.outbox.OutboxWriter;
import com.pixwallet.payments.saga.KafkaConfig;
import java.time.Clock;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Expires due PENDING charges with the same conditional update the payment uses, so expiry and payment
 * cannot both win. {@code charges.expiry.enabled=false} turns the schedule off (tests call runOnce()).
 */
@Component
public class ChargeExpiryJob {

    private static final Logger log = LoggerFactory.getLogger(ChargeExpiryJob.class);
    private static final int BATCH = 100;

    private final ChargeRepository charges;
    private final OutboxWriter outbox;
    private final TransactionTemplate tx;
    private final Clock clock;
    private final boolean enabled;

    public ChargeExpiryJob(ChargeRepository charges, OutboxWriter outbox, TransactionTemplate tx, Clock clock,
                           @Value("${charges.expiry.enabled:true}") boolean enabled) {
        this.charges = charges;
        this.outbox = outbox;
        this.tx = tx;
        this.clock = clock;
        this.enabled = enabled;
    }

    @Scheduled(fixedDelay = 1000)
    void tick() {
        if (!enabled) return;
        try {
            runOnce();
        } catch (RuntimeException e) {
            log.warn("charge expiry pass failed, retrying next tick: {}", e.toString());
        }
    }

    /** One batch: status changes and their ChargeExpired events commit together. Returns the expired ids. */
    public List<UUID> runOnce() {
        List<UUID> expired = tx.execute(s -> {
            var due = charges.expireDue(clock.instant(), BATCH);
            due.forEach(c -> outbox.enqueue(KafkaConfig.PAYMENTS_EVENTS, c.id().toString(), EventEnvelope.of(
                    "ChargeExpired", c.id().toString(), Map.of("chargeId", c.id(),
                            "merchantAccountId", c.merchantAccountId(), "amountCents", c.amountCents()))));
            return due.stream().map(ChargeRepository.Expired::id).toList();
        });
        if (!expired.isEmpty()) log.info("charges expired count={}", expired.size());
        return expired;
    }
}
