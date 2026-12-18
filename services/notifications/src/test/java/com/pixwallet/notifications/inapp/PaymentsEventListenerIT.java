package com.pixwallet.notifications.inapp;

import static org.assertj.core.api.Assertions.assertThat;

import com.pixwallet.messaging.EventEnvelope;
import com.pixwallet.notifications.AbstractNotificationsIT;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tools.jackson.databind.JsonNode;

class PaymentsEventListenerIT extends AbstractNotificationsIT {

    private static final UUID CASH_IN = UUID.fromString("00000000-0000-0000-0000-000000000001");

    private static Map<String, Object> transfer(String kind, UUID id, UUID charge, UUID payer, UUID payee) {
        var m = new HashMap<String, Object>();
        m.put("transferId", id);
        m.put("kind", kind);
        m.put("chargeId", charge);
        m.put("payerAccountId", payer);
        m.put("payeeAccountId", payee);
        m.put("amountCents", 1234);
        return m;
    }

    private void configureWebhook(UUID merchant) {
        jdbc.sql("INSERT INTO webhook_endpoints (merchant_account_id, url, secret) VALUES (?, 'https://93.184.215.14/h', 's')")
                .param(merchant).update();
    }

    private List<Map<String, Object>> deliveries(UUID merchant) {
        return jdbc.sql("SELECT event_type, body, status FROM webhook_deliveries WHERE merchant_account_id = ? ORDER BY created_at")
                .param(merchant).query().listOfRows();
    }

    @ParameterizedTest
    @CsvSource(value = {"DEPOSIT,,DEPOSIT_RECEIVED", "TRANSFER,TRANSFER_SENT,TRANSFER_RECEIVED",
            "CHARGE_PAYMENT,CHARGE_PAID,CHARGE_RECEIVED", "REFUND,REFUND_SENT,REFUND_RECEIVED"})
    void transferCompletedMapsToInAppNotifications(String kind, String payerType, String payeeType) throws Exception {
        UUID id = UUID.randomUUID(), payer = "DEPOSIT".equals(kind) ? CASH_IN : UUID.randomUUID(), payee = UUID.randomUUID();
        UUID charge = "TRANSFER".equals(kind) || "DEPOSIT".equals(kind) ? null : UUID.randomUUID();
        publish(event("TransferCompleted", id.toString(), transfer(kind, id, charge, payer, payee)));
        fence(id.toString());

        assertThat(notificationTypes(payee)).containsExactly(payeeType);
        assertThat(notificationTypes(payer)).isEqualTo(payerType == null ? List.of() : List.of(payerType));
        var row = jdbc.sql("SELECT amount_cents, transfer_id, charge_id FROM notifications WHERE account_id = ?")
                .param(payee).query().singleRow();
        assertThat(row.get("amount_cents")).isEqualTo(1234L);
        assertThat(row.get("transfer_id")).isEqualTo(id);
        assertThat(row.get("charge_id")).isEqualTo(charge);
    }

    @Test
    void refundCompletedCreatesWebhookForMerchantWhenConfigured() throws Exception {
        UUID id = UUID.randomUUID(), merchant = UUID.randomUUID(), payer = UUID.randomUUID(), charge = UUID.randomUUID();
        configureWebhook(merchant);
        var ev = event("TransferCompleted", id.toString(), transfer("REFUND", id, charge, merchant, payer));
        publish(ev);
        fence(id.toString());

        var rows = deliveries(merchant);
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0)).containsEntry("event_type", "refund.completed").containsEntry("status", "PENDING");
        JsonNode body = TEST_JSON.readTree((String) rows.get(0).get("body"));
        assertThat(body.path("type").asString()).isEqualTo("refund.completed");
        assertThat(body.path("occurredAt").asString()).isEqualTo(ev.occurredAt().toString());
        assertThat(body.path("data").path("chargeId").asString()).isEqualTo(charge.toString());
        assertThat(body.path("data").path("refundTransferId").asString()).isEqualTo(id.toString());
        assertThat(body.path("data").path("amountCents").asLong()).isEqualTo(1234);
    }

    @Test
    void transferFailedNotifiesPayerWithReasonAndRefundFailureHitsWebhook() throws Exception {
        UUID id = UUID.randomUUID(), merchant = UUID.randomUUID(), payee = UUID.randomUUID(), charge = UUID.randomUUID();
        configureWebhook(merchant);
        var payload = transfer("REFUND", id, charge, merchant, payee);
        payload.put("status", "REJECTED_FUNDS");
        payload.put("reason", "INSUFFICIENT_FUNDS");
        publish(event("TransferFailed", id.toString(), payload));
        fence(id.toString());

        assertThat(notificationTypes(merchant)).containsExactly("TRANSFER_FAILED");
        assertThat(jdbc.sql("SELECT reason FROM notifications WHERE account_id = ?").param(merchant)
                .query(String.class).single()).isEqualTo("INSUFFICIENT_FUNDS");
        assertThat(notificationCount(payee)).isZero();
        var rows = deliveries(merchant);
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0)).containsEntry("event_type", "refund.failed");
        assertThat(TEST_JSON.readTree((String) rows.get(0).get("body")).path("data").path("reason").asString())
                .isEqualTo("INSUFFICIENT_FUNDS");
    }

    @Test
    void failedDepositNotifiesNobody() throws Exception {
        UUID id = UUID.randomUUID(), payee = UUID.randomUUID();
        var payload = transfer("DEPOSIT", id, null, CASH_IN, payee);
        payload.put("status", "REJECTED_FUNDS");
        payload.put("reason", "X");
        publish(event("TransferFailed", id.toString(), payload));
        fence(id.toString());

        assertThat(notificationCount(payee)).isZero();
        assertThat(notificationCount(CASH_IN)).isZero();
    }

    @Test
    void chargePaidHasNoInAppNotificationAndWebhookOnlyWhenConfigured() throws Exception {
        UUID withHook = UUID.randomUUID(), withoutHook = UUID.randomUUID(), payer = UUID.randomUUID();
        configureWebhook(withHook);
        for (UUID merchant : List.of(withHook, withoutHook)) {
            UUID charge = UUID.randomUUID();
            publish(event("ChargePaid", charge.toString(), Map.of("chargeId", charge, "merchantAccountId", merchant,
                    "payerAccountId", payer, "amountCents", 500)));
            fence(charge.toString());
        }

        assertThat(notificationCount(withHook) + notificationCount(withoutHook) + notificationCount(payer)).isZero();
        assertThat(deliveries(withoutHook)).isEmpty();
        var rows = deliveries(withHook);
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0)).containsEntry("event_type", "charge.paid");
        JsonNode data = TEST_JSON.readTree((String) rows.get(0).get("body")).path("data");
        assertThat(data.path("payerAccountId").asString()).isEqualTo(payer.toString());
        assertThat(data.path("amountCents").asLong()).isEqualTo(500);
    }

    @Test
    void chargeExpiredNotifiesMerchantAndCreatesWebhook() throws Exception {
        UUID charge = UUID.randomUUID(), merchant = UUID.randomUUID();
        configureWebhook(merchant);
        publish(event("ChargeExpired", charge.toString(), Map.of("chargeId", charge, "merchantAccountId", merchant,
                "amountCents", 700)));
        fence(charge.toString());

        assertThat(notificationTypes(merchant)).containsExactly("CHARGE_EXPIRED");
        var rows = deliveries(merchant);
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0)).containsEntry("event_type", "charge.expired");
    }

    @Test
    void redeliveredEventIsProcessedOnce() throws Exception {
        UUID id = UUID.randomUUID(), merchant = UUID.randomUUID(), payee = UUID.randomUUID(), charge = UUID.randomUUID();
        configureWebhook(merchant);
        EventEnvelope ev = event("TransferCompleted", id.toString(), transfer("REFUND", id, charge, merchant, payee));
        publish(ev);
        publish(ev);
        fence(id.toString());

        assertThat(notificationCount(merchant)).isEqualTo(1);
        assertThat(notificationCount(payee)).isEqualTo(1);
        assertThat(deliveries(merchant)).hasSize(1);
    }

    @Test
    void unknownEventTypeIsSkipped() throws Exception {
        String key = UUID.randomUUID().toString();
        EventEnvelope unknown = event("SomethingNew", key, Map.of("x", 1));
        publish(unknown);
        fence(key);

        assertThat(jdbc.sql("SELECT count(*) FROM inbox WHERE event_id = ?").param(unknown.eventId())
                .query(Integer.class).single()).isZero();
        assertThat(read("payments.events.DLT", r -> r.value().contains(unknown.eventId().toString()), 0)).isEmpty();
    }

    @Test
    void malformedEnvelopeGoesToDlt() throws Exception {
        String garbage = "{not json " + UUID.randomUUID();
        publish(UUID.randomUUID().toString(), garbage);

        Awaitility.await().atMost(Duration.ofSeconds(60)).until(
                () -> !read("payments.events.DLT", r -> garbage.equals(r.value()), 1).isEmpty());
    }

    @Test
    void knownEventWithMissingFieldGoesToDltAndLeavesNoRows() throws Exception {
        UUID merchant = UUID.randomUUID();
        EventEnvelope bad = event("ChargeExpired", UUID.randomUUID().toString(), Map.of("merchantAccountId", merchant));
        publish(bad);

        Awaitility.await().atMost(Duration.ofSeconds(60)).until(
                () -> !read("payments.events.DLT", r -> r.value().contains(bad.eventId().toString()), 1).isEmpty());
        assertThat(notificationCount(merchant)).isZero();
        assertThat(jdbc.sql("SELECT count(*) FROM inbox WHERE event_id = ?").param(bad.eventId())
                .query(Integer.class).single()).isZero();
    }

    /** A DB outage longer than the old 3 x 1s retry budget must delay the event, not drop it to the DLT. */
    @Test
    void transientDbOutageRetriesUntilRecoveryWithoutDlt() throws Exception {
        UUID charge = UUID.randomUUID(), merchant = UUID.randomUUID();
        configureWebhook(merchant);
        jdbc.sql("ALTER TABLE notifications RENAME TO notifications_off").update();
        var ev = event("ChargeExpired", charge.toString(), Map.of("chargeId", charge, "merchantAccountId", merchant,
                "amountCents", 700));
        try {
            publish(ev);
            Thread.sleep(8_000);
            assertThat(notificationCount(merchant, "notifications_off")).isZero();
        } finally {
            jdbc.sql("ALTER TABLE notifications_off RENAME TO notifications").update();
        }

        Awaitility.await().atMost(Duration.ofSeconds(60)).until(() -> notificationCount(merchant) == 1);
        assertThat(deliveries(merchant)).hasSize(1);
        assertThat(read("payments.events.DLT", r -> r.value().contains(ev.eventId().toString()), 0)).isEmpty();
    }

    private int notificationCount(UUID account, String table) {
        return jdbc.sql("SELECT count(*) FROM " + table + " WHERE account_id = ?").param(account)
                .query(Integer.class).single();
    }
}
