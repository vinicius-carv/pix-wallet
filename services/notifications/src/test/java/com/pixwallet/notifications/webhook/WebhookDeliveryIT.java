package com.pixwallet.notifications.webhook;

import static org.assertj.core.api.Assertions.assertThat;

import com.pixwallet.notifications.AbstractNotificationsIT;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.function.IntSupplier;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;

/** Workers run in this context only (own queues), and the context is closed afterwards so no worker lingers. */
@TestPropertySource(properties = {"webhooks.enabled=true", "webhooks.queue=it-deliveries", "webhooks.dlq=it-deliveries-dlq",
        "webhooks.backoff-base=200ms", "webhooks.backoff-cap=1s", "webhooks.give-up-after=60s", "webhooks.poll-wait=1s", "webhooks.requeue-after=5m"})
@Import(WebhookDeliveryIT.AllowPrivate.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class WebhookDeliveryIT extends AbstractNotificationsIT {

    @TestConfiguration
    static class AllowPrivate {
        @Bean @Primary WebhookUrlValidator permissiveValidator() {
            return new WebhookUrlValidator(true, java.net.InetAddress::getAllByName);
        }
    }

    record Hit(String deliveryId, String eventType, String signature, String body) {}

    /** A merchant stub; {@code answer} maps the request number (1-based) to a status; a delay simulates a hang. */
    static class Merchant implements AutoCloseable {
        final HttpServer server;
        final List<Hit> hits = new CopyOnWriteArrayList<>();

        Merchant(java.util.function.IntUnaryOperator answer, long delayMillis) throws IOException {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.setExecutor(Executors.newCachedThreadPool());
            server.createContext("/h", ex -> {
                var h = ex.getRequestHeaders();
                hits.add(new Hit(h.getFirst("X-Delivery-Id"), h.getFirst("X-Event-Type"), h.getFirst("X-Signature"),
                        new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)));
                try {
                    Thread.sleep(delayMillis);
                } catch (InterruptedException ignored) {
                    // server shutdown
                }
                try {
                    ex.sendResponseHeaders(answer.applyAsInt(hits.size()), -1);
                } catch (IOException ignored) {
                    // client gave up
                }
                ex.close();
            });
            server.start();
        }

        String url() {
            return "http://127.0.0.1:" + server.getAddress().getPort() + "/h";
        }

        @Override public void close() {
            server.stop(0);
        }
    }

    @Autowired SqsClient sqs;
    @Autowired WebhookQueues queues;

    @AfterEach
    void clean() {
        jdbc.sql("DELETE FROM webhook_deliveries").update();
        jdbc.sql("DELETE FROM webhook_endpoints").update();
    }

    private UUID merchant(String url, String secret) {
        UUID m = UUID.randomUUID();
        jdbc.sql("INSERT INTO webhook_endpoints (merchant_account_id, url, secret) VALUES (?, ?, ?)")
                .param(m).param(url).param(secret).update();
        return m;
    }

    private UUID delivery(UUID m, String ageSeconds) {
        UUID id = UUID.randomUUID();
        jdbc.sql("""
                INSERT INTO webhook_deliveries (id, merchant_account_id, event_type, body, created_at)
                VALUES (?, ?, 'charge.paid', '{"type":"charge.paid",  "n":1}', now() - make_interval(secs => ?))""")
                .param(id).param(m).param(Double.parseDouble(ageSeconds)).update();
        return id;
    }

    private Map<String, Object> row(UUID id) {
        return jdbc.sql("SELECT status, attempts, last_status_code, last_error FROM webhook_deliveries WHERE id = ?")
                .param(id).query().singleRow();
    }

    private void awaitStatus(UUID id, String status, int seconds) {
        Awaitility.await().atMost(Duration.ofSeconds(seconds)).untilAsserted(
                () -> assertThat(row(id)).containsEntry("status", status));
    }

    @Test
    void failsThenSucceedsWithSameDeliveryId() throws Exception {
        try (var stub = new Merchant(n -> n == 1 ? 500 : 200, 0)) {
            UUID m = merchant(stub.url(), "whsec_test");
            UUID id = delivery(m, "0");

            awaitStatus(id, "DELIVERED", 20);

            assertThat(stub.hits).hasSize(2);
            assertThat(stub.hits).extracting(Hit::deliveryId).containsOnly(id.toString());
            for (Hit h : stub.hits) {
                assertThat(h.eventType()).isEqualTo("charge.paid");
                assertThat(h.body()).isEqualTo("{\"type\":\"charge.paid\",  \"n\":1}"); // stored text, byte for byte
                long t = Long.parseLong(h.signature().substring(2, h.signature().indexOf(',')));
                assertThat(h.signature()).isEqualTo(WebhookSigner.sign("whsec_test", t, h.body()));
            }
            assertThat(row(id)).containsEntry("attempts", 2).containsEntry("last_status_code", 200);
        }
    }

    @Test
    void givesUpAfterWindowAndSendsToDlq() throws Exception {
        try (var stub = new Merchant(n -> 503, 0)) {
            UUID id = delivery(merchant(stub.url(), "whsec_x"), "58"); // 2 s left of the 60 s window

            awaitStatus(id, "DEAD", 20);

            assertThat(row(id).get("last_status_code")).isEqualTo(503);
            Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                var msgs = sqs.receiveMessage(ReceiveMessageRequest.builder().queueUrl(queues.dlqUrl())
                        .maxNumberOfMessages(10).waitTimeSeconds(1).visibilityTimeout(0).build()).messages();
                assertThat(msgs).extracting(software.amazon.awssdk.services.sqs.model.Message::body)
                        .contains(id.toString());
            });
        }
    }

    @Test
    void removedEndpointDiscardsDelivery() throws Exception {
        try (var stub = new Merchant(n -> 200, 0)) {
            UUID m = merchant(stub.url(), "whsec_x");
            UUID id = delivery(m, "0");
            jdbc.sql("DELETE FROM webhook_endpoints WHERE merchant_account_id = ?").param(m).update();

            awaitStatus(id, "DISCARDED", 20);

            Thread.sleep(1500);
            assertThat(stub.hits).isEmpty();
            assertThat(row(id)).containsEntry("status", "DISCARDED");
        }
    }

    @Test
    void hangingEndpointDoesNotBlockOthers() throws Exception {
        try (var hang = new Merchant(n -> 200, 30_000); var ok = new Merchant(n -> 200, 0)) {
            UUID a = delivery(merchant(hang.url(), "whsec_a"), "0");
            UUID b = delivery(merchant(ok.url(), "whsec_b"), "0");

            awaitStatus(b, "DELIVERED", 10);

            Awaitility.await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                var r = row(a);
                assertThat((Integer) r.get("attempts")).isGreaterThanOrEqualTo(1);
                assertThat((String) r.get("last_error")).contains("timeout");
                assertThat(r).containsEntry("status", "PENDING");
            });
        }
    }

    @Test
    void queueCarriesRedrivePolicyToTheDlq() {
        var attrs = sqs.getQueueAttributes(b -> b.queueUrl(queues.queueUrl())
                .attributeNames(software.amazon.awssdk.services.sqs.model.QueueAttributeName.REDRIVE_POLICY)).attributes();
        String policy = attrs.get(software.amazon.awssdk.services.sqs.model.QueueAttributeName.REDRIVE_POLICY);
        assertThat(policy).contains("it-deliveries-dlq").containsPattern("\"maxReceiveCount\"\\s*:\\s*\"?5\"?");
    }

    @Test
    void rowWhoseQueueMessageWasLostIsRequeuedAfterTheLease() throws Exception {
        try (var stub = new Merchant(n -> 200, 0)) {
            UUID id = delivery(merchant(stub.url(), "whsec_x"), "0");
            // marked enqueued long ago, and no message exists
            jdbc.sql("UPDATE webhook_deliveries SET enqueued = TRUE, enqueued_at = now() - interval '10 minutes' WHERE id = ?")
                    .param(id).update();

            awaitStatus(id, "DELIVERED", 20);
            assertThat(stub.hits).hasSize(1);
        }
    }

    @Test
    void trickledBodyPastTheRequestTimeoutIsATimeoutFailure() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(Executors.newCachedThreadPool());
        server.createContext("/h", ex -> {
            try {
                ex.sendResponseHeaders(200, 100); // headers at once, then a body that never completes in time
                var out = ex.getResponseBody();
                for (int i = 0; i < 100; i++) {
                    out.write('x');
                    out.flush();
                    Thread.sleep(200);
                }
            } catch (Exception ignored) {
                // client cancelled
            } finally {
                ex.close();
            }
        });
        server.start();
        try {
            UUID id = delivery(merchant("http://127.0.0.1:" + server.getAddress().getPort() + "/h", "whsec_x"), "0");
            Awaitility.await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                var r = row(id);
                assertThat((Integer) r.get("attempts")).isGreaterThanOrEqualTo(1);
                assertThat((String) r.get("last_error")).contains("timeout");
                assertThat(r).containsEntry("status", "PENDING");
            });
        } finally {
            server.stop(0);
        }
    }

    @Test
    void duplicateQueueMessageDoesNotDoublePost() throws Exception {
        try (var stub = new Merchant(n -> 200, 300)) {
            UUID id = delivery(merchant(stub.url(), "whsec_x"), "0");
            for (int i = 0; i < 2; i++) {
                sqs.sendMessage(b -> b.queueUrl(queues.queueUrl()).messageBody(id.toString()));
            }

            awaitStatus(id, "DELIVERED", 20);

            Thread.sleep(2000);
            assertThat(stub.hits).hasSize(1);
        }
    }
}
