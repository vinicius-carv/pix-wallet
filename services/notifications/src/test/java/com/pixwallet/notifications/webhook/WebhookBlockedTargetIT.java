package com.pixwallet.notifications.webhook;

import static org.assertj.core.api.Assertions.assertThat;

import com.pixwallet.notifications.AbstractNotificationsIT;
import com.sun.net.httpserver.HttpServer;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;

/** DNS rebinding: the host is public at PUT time but resolves to loopback when the attempt is made. */
@TestPropertySource(properties = {"webhooks.enabled=true", "webhooks.queue=blocked-deliveries",
        "webhooks.dlq=blocked-deliveries-dlq", "webhooks.backoff-base=200ms", "webhooks.give-up-after=60s"})
@Import(WebhookBlockedTargetIT.Rebinding.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class WebhookBlockedTargetIT extends AbstractNotificationsIT {

    @TestConfiguration
    static class Rebinding {
        @Bean @Primary WebhookUrlValidator strictValidator() {
            return new WebhookUrlValidator(false, host -> new InetAddress[] {InetAddress.getByAddress(new byte[] {127, 0, 0, 1})});
        }
    }

    @Test
    void targetResolvingToInternalAddressFailsTheAttemptWithoutHttpCall() throws Exception {
        var hits = new AtomicInteger();
        HttpServer stub = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        stub.createContext("/h", ex -> {
            hits.incrementAndGet();
            ex.sendResponseHeaders(200, -1);
            ex.close();
        });
        stub.start();
        try {
            UUID m = UUID.randomUUID(), id = UUID.randomUUID();
            jdbc.sql("INSERT INTO webhook_endpoints (merchant_account_id, url, secret) VALUES (?, ?, 'whsec_x')")
                    .param(m).param("http://merchant.example:" + stub.getAddress().getPort() + "/h?token=abc").update();
            jdbc.sql("INSERT INTO webhook_deliveries (id, merchant_account_id, event_type, body) VALUES (?, ?, 'charge.paid', '{}')")
                    .param(id).param(m).update();

            Awaitility.await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                var r = jdbc.sql("SELECT status, attempts, last_error FROM webhook_deliveries WHERE id = ?")
                        .param(id).query().singleRow();
                assertThat((Integer) r.get("attempts")).isGreaterThanOrEqualTo(1);
                assertThat(r).containsEntry("last_error", "blocked target").containsEntry("status", "PENDING");
            });
            assertThat(hits).hasValue(0);
        } finally {
            stub.stop(0);
            jdbc.sql("DELETE FROM webhook_deliveries").update();
        }
    }
}
