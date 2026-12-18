package com.pixwallet.notifications.webhook;

import static org.assertj.core.api.Assertions.assertThat;

import com.pixwallet.notifications.AbstractNotificationsIT;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/** The SQL that Task 4's SQS delivery relies on. */
class DeliveryRepositoryIT extends AbstractNotificationsIT {

    @Autowired DeliveryRepository repo;
    @Autowired WebhookEndpointService endpoints;
    @Autowired TransactionTemplate tx;

    private static <T> T inTx(TransactionTemplate t, java.util.function.Supplier<T> f) {
        return t.execute(s -> f.get());
    }

    private UUID configured() {
        UUID m = UUID.randomUUID();
        jdbc.sql("INSERT INTO webhook_endpoints (merchant_account_id, url, secret) VALUES (?, 'https://93.184.215.14/h', 'whsec_x')")
                .param(m).update();
        return m;
    }

    private String status(UUID id) {
        return jdbc.sql("SELECT status FROM webhook_deliveries WHERE id = ?").param(id).query(String.class).single();
    }

    private UUID create(UUID m, String body) {
        assertThat(repo.createIfConfigured(m, "charge.paid", body)).isTrue();
        return jdbc.sql("SELECT id FROM webhook_deliveries WHERE merchant_account_id = ? ORDER BY created_at DESC LIMIT 1")
                .param(m).query(UUID.class).single();
    }

    @Test
    void lifecycle() {
        UUID m = configured();
        String body = "{\"type\":\"charge.paid\",  \"exact\":\"bytes\"}";
        UUID id = create(m, body);

        assertThat(inTx(tx, () -> repo.lockDue(1000, 300))).contains(id);
        tx.executeWithoutResult(s -> repo.markEnqueued(id));
        assertThat(inTx(tx, () -> repo.lockDue(1000, 300))).doesNotContain(id);

        var d = inTx(tx, () -> repo.lockForAttempt(id)).orElseThrow();
        assertThat(d.body()).isEqualTo(body); // same string, whitespace included
        assertThat(d.attempts()).isZero();
        assertThat(endpoints.find(m)).get().extracting(WebhookEndpointService.Endpoint::secret).isEqualTo("whsec_x");

        assertThat(inTx(tx, () -> repo.recordFailure(id, 500, "boom", 3600, 86400))).isEqualTo("PENDING");
        assertThat(status(id)).isEqualTo("PENDING");
        assertThat(inTx(tx, () -> repo.lockDue(1000, 300))).doesNotContain(id); // not due yet
        var row = jdbc.sql("SELECT attempts, last_status_code, last_error, enqueued FROM webhook_deliveries WHERE id = ?")
                .param(id).query().singleRow();
        assertThat(row).containsEntry("attempts", 1).containsEntry("last_status_code", 500)
                .containsEntry("last_error", "boom").containsEntry("enqueued", false);

        tx.executeWithoutResult(s -> repo.recordSuccess(id, 204));
        assertThat(status(id)).isEqualTo("DELIVERED");
        assertThat(inTx(tx, () -> repo.lockForAttempt(id))).isEmpty(); // not PENDING anymore
        assertThat(jdbc.sql("SELECT delivered_at IS NOT NULL FROM webhook_deliveries WHERE id = ?").param(id)
                .query(Boolean.class).single()).isTrue();
    }

    @Test
    void failureBeyondGiveUpWindowMakesDeliveryDeadUsingDbTime() {
        UUID id = create(configured(), "{}");
        jdbc.sql("UPDATE webhook_deliveries SET created_at = now() - interval '23 hours 59 minutes' WHERE id = ?")
                .param(id).update();
        assertThat(inTx(tx, () -> repo.recordFailure(id, 503, "x", 30, 86400))).isEqualTo("PENDING"); // 23:59:30 < 24h
        assertThat(inTx(tx, () -> repo.recordFailure(id, 503, "x", 120, 86400))).isEqualTo("DEAD");
        assertThat(status(id)).isEqualTo("DEAD");
    }

    @Test
    void lockForAttemptIgnoresRowsNotDueYet() {
        UUID id = create(configured(), "{}");
        tx.executeWithoutResult(s -> repo.recordFailure(id, 500, "x", 3600, 86400 * 7));
        assertThat(inTx(tx, () -> repo.lockForAttempt(id))).isEmpty(); // a duplicate message must not skip the backoff
    }

    @Test
    void discardedIsTerminal() {
        UUID discarded = create(configured(), "{}");
        tx.executeWithoutResult(s -> repo.markDiscarded(discarded));
        assertThat(status(discarded)).isEqualTo("DISCARDED");
        assertThat(inTx(tx, () -> repo.lockForAttempt(discarded))).isEmpty();
        assertThat(inTx(tx, () -> repo.lockDue(1000, 300))).doesNotContain(discarded);
    }

    @Test
    void enqueuedRowIsPickedAgainOnlyAfterTheLease() {
        UUID id = create(configured(), "{}");
        tx.executeWithoutResult(s -> repo.markEnqueued(id));
        assertThat(inTx(tx, () -> repo.lockDue(1000, 300))).doesNotContain(id);
        jdbc.sql("UPDATE webhook_deliveries SET enqueued_at = now() - interval '10 minutes' WHERE id = ?").param(id).update();
        assertThat(inTx(tx, () -> repo.lockDue(1000, 300))).contains(id);
    }

    @Test
    void lockForAttemptSkipsRowsHeldByAnotherTransaction() {
        UUID id = create(configured(), "{}");
        var other = new TransactionTemplate(tx.getTransactionManager());
        other.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        tx.executeWithoutResult(s -> {
            repo.lockForAttempt(id).orElseThrow();
            assertThat(inTx(other, () -> repo.lockForAttempt(id))).isEmpty(); // another worker must not see the row
        });
    }

    @Test
    void noRowWithoutConfiguredWebhookAndListShowsDeliveries() {
        assertThat(repo.createIfConfigured(UUID.randomUUID(), "charge.paid", "{}")).isFalse();

        UUID m = configured();
        create(m, "{}");
        var r = httpGet("/merchants/" + m + "/webhook/deliveries");
        assertThat(r.status()).isEqualTo(200);
        assertThat(r.body()).hasSize(1);
        assertThat(r.body().get(0).path("status").asString()).isEqualTo("PENDING");
        assertThat(r.body().get(0).path("eventType").asString()).isEqualTo("charge.paid");
        assertThat(r.body().get(0).has("deliveryId")).isTrue();
        assertThat(r.body().get(0).has("body")).isFalse();
    }
}
