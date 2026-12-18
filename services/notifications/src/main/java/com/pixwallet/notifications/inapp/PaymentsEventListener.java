package com.pixwallet.notifications.inapp;

import com.pixwallet.messaging.EventEnvelope;
import com.pixwallet.messaging.inbox.Inbox;
import com.pixwallet.notifications.KafkaConfig;
import com.pixwallet.notifications.Mask;
import com.pixwallet.notifications.webhook.DeliveryRepository;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Turns payments events into in-app notifications and webhook delivery rows. Inbox dedupe and all inserts commit
 * in one transaction; the offset is committed only afterwards.
 */
@Component
public class PaymentsEventListener {

    private static final Logger log = LoggerFactory.getLogger(PaymentsEventListener.class);
    static final String CONSUMER = "notifications";
    private static final Set<String> KNOWN = Set.of("TransferCompleted", "TransferFailed", "ChargePaid", "ChargeExpired");
    private static final UUID CASH_IN = UUID.fromString("00000000-0000-0000-0000-000000000001");
    /** kind -> {payer type, payee type}; null means no notification for that party. */
    private static final Map<String, String[]> COMPLETED = Map.of(
            "DEPOSIT", new String[] {null, "DEPOSIT_RECEIVED"},
            "TRANSFER", new String[] {"TRANSFER_SENT", "TRANSFER_RECEIVED"},
            "CHARGE_PAYMENT", new String[] {"CHARGE_PAID", "CHARGE_RECEIVED"},
            "REFUND", new String[] {"REFUND_SENT", "REFUND_RECEIVED"});

    private final NotificationRepository notifications;
    private final DeliveryRepository deliveries;
    private final Inbox inbox;
    private final TransactionTemplate tx;
    private final JsonMapper mapper;

    public PaymentsEventListener(NotificationRepository notifications, DeliveryRepository deliveries, Inbox inbox,
                                 TransactionTemplate tx, JsonMapper mapper) {
        this.notifications = notifications;
        this.deliveries = deliveries;
        this.inbox = inbox;
        this.tx = tx;
        this.mapper = mapper;
    }

    @KafkaListener(topics = KafkaConfig.PAYMENTS_EVENTS, groupId = CONSUMER)
    public void onEvent(String value) {
        EventEnvelope env = mapper.readValue(value, EventEnvelope.class);
        if (env.eventId() == null || env.type() == null || env.payload() == null) {
            throw new IllegalArgumentException("malformed envelope");
        }
        if (!KNOWN.contains(env.type())) { // forward-compatible: not an error, not a DLT
            log.debug("skipping unknown event type={} eventId={}", env.type(), env.eventId());
            return;
        }
        MDC.put("event_id", env.eventId().toString());
        try {
            tx.executeWithoutResult(s -> {
                if (!inbox.markProcessed(CONSUMER, env.eventId())) {
                    log.info("duplicate payments event skipped type={} eventId={}", env.type(), env.eventId());
                    return;
                }
                handle(env);
            });
        } finally {
            MDC.remove("event_id");
        }
    }

    private void handle(EventEnvelope env) {
        JsonNode p = env.payload();
        switch (env.type()) {
            case "TransferCompleted" -> completed(env, p);
            case "TransferFailed" -> failed(env, p);
            case "ChargePaid" -> {
                UUID merchant = uuid(p, "merchantAccountId", true);
                webhook(env, merchant, "charge.paid", data("chargeId", uuid(p, "chargeId", true),
                        "amountCents", amount(p), "payerAccountId", uuid(p, "payerAccountId", true)));
            }
            case "ChargeExpired" -> {
                UUID merchant = uuid(p, "merchantAccountId", true);
                UUID charge = uuid(p, "chargeId", true);
                notifications.insert(merchant, "CHARGE_EXPIRED", amount(p), null, charge, null);
                webhook(env, merchant, "charge.expired", data("chargeId", charge, "amountCents", amount(p)));
                log.info("notified expired charge account={}", Mask.tail(merchant));
            }
            default -> throw new IllegalStateException(env.type());
        }
    }

    private void completed(EventEnvelope env, JsonNode p) {
        String kind = text(p, "kind");
        UUID transfer = uuid(p, "transferId", true);
        UUID charge = uuid(p, "chargeId", false);
        UUID payer = uuid(p, "payerAccountId", true);
        UUID payee = uuid(p, "payeeAccountId", true);
        long amount = amount(p);
        String[] types = COMPLETED.get(kind);
        if (types == null) {
            log.warn("skipping TransferCompleted with unknown kind={}", kind);
            return;
        }
        if (types[0] != null) notifications.insert(payer, types[0], amount, transfer, charge, null);
        notifications.insert(payee, types[1], amount, transfer, charge, null);
        if ("REFUND".equals(kind)) {
            webhook(env, payer, "refund.completed",
                    data("chargeId", charge, "refundTransferId", transfer, "amountCents", amount));
        }
        log.info("notified transfer kind={} payer={} payee={}", kind, Mask.tail(payer), Mask.tail(payee));
    }

    private void failed(EventEnvelope env, JsonNode p) {
        UUID payer = uuid(p, "payerAccountId", true);
        if (CASH_IN.equals(payer)) return; // a failed deposit has nobody to tell
        String kind = text(p, "kind");
        UUID transfer = uuid(p, "transferId", true);
        UUID charge = uuid(p, "chargeId", false);
        long amount = amount(p);
        String reason = p.path("reason").asString(null);
        notifications.insert(payer, "TRANSFER_FAILED", amount, transfer, charge, reason);
        if ("REFUND".equals(kind)) {
            webhook(env, payer, "refund.failed",
                    data("chargeId", charge, "refundTransferId", transfer, "amountCents", amount, "reason", reason));
        }
        log.info("notified failed transfer kind={} payer={}", kind, Mask.tail(payer));
    }

    /** The body is serialized once, here: it is stored and later sent and signed byte for byte. */
    private void webhook(EventEnvelope env, UUID merchant, String type, Map<String, Object> data) {
        var body = new LinkedHashMap<String, Object>();
        body.put("type", type);
        body.put("occurredAt", env.occurredAt() == null ? null : env.occurredAt().toString());
        body.put("data", data);
        if (deliveries.createIfConfigured(merchant, type, mapper.writeValueAsString(body))) {
            log.info("webhook delivery created type={} merchant={}", type, Mask.tail(merchant));
        }
    }

    private static Map<String, Object> data(Object... kv) {
        var m = new LinkedHashMap<String, Object>();
        for (int i = 0; i < kv.length; i += 2) m.put((String) kv[i], kv[i + 1]);
        return m;
    }

    private static String text(JsonNode p, String field) {
        JsonNode n = p.path(field);
        if (!n.isString()) throw new IllegalArgumentException("missing " + field);
        return n.asString();
    }

    private static UUID uuid(JsonNode p, String field, boolean required) {
        JsonNode n = p.path(field);
        if (n.isNull() || n.isMissingNode()) {
            if (required) throw new IllegalArgumentException("missing " + field);
            return null;
        }
        return UUID.fromString(text(p, field));
    }

    private static long amount(JsonNode p) {
        JsonNode n = p.path("amountCents");
        if (!n.isIntegralNumber()) throw new IllegalArgumentException("missing amountCents");
        return n.asLong();
    }
}
