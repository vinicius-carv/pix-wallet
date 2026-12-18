package com.pixwallet.notifications;

import com.pixwallet.messaging.EventEnvelope;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Predicate;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.MediaType;
import org.springframework.http.client.ClientHttpResponse;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.client.RestClient;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Singleton containers: started once per JVM, reaped by Ryuk; one Spring context shared by all ITs. */
@SpringBootTest(classes = NotificationsApplication.class,
        // delivery workers off by default: only the webhook delivery ITs turn them on, in their own contexts
        properties = {"spring.config.name=notifications,application", "webhooks.enabled=false"},
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
public abstract class AbstractNotificationsIT {

    protected static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:17");
    protected static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.9.1");
    protected static final GenericContainer<?> ELASTICMQ =
            new GenericContainer<>("softwaremill/elasticmq-native:1.6.16").withExposedPorts(9324);
    protected static final JsonMapper TEST_JSON = JsonMapper.builder().build();

    protected record Stub(int status, String body) {}

    /** Per-account answers of the stand-in accounts service; an unknown id gets a bare 404 (no ACCOUNT_NOT_FOUND). */
    private static final Map<UUID, Stub> ACCOUNT_STUBS = new ConcurrentHashMap<>();
    private static final HttpServer ACCOUNTS;

    static {
        POSTGRES.start();
        KAFKA.start();
        ELASTICMQ.start();
        try {
            ACCOUNTS = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
        ACCOUNTS.createContext("/accounts/", ex -> {
            String id = ex.getRequestURI().getPath().substring("/accounts/".length());
            Stub s = ACCOUNT_STUBS.getOrDefault(UUID.fromString(id), new Stub(404, "not here"));
            byte[] b = s.body().getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().add("Content-Type", "application/json");
            ex.sendResponseHeaders(s.status(), b.length);
            ex.getResponseBody().write(b);
            ex.close();
        });
        ACCOUNTS.start();
    }

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        r.add("spring.datasource.username", POSTGRES::getUsername);
        r.add("spring.datasource.password", POSTGRES::getPassword);
        r.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        r.add("outbox.relay.interval", () -> "100ms");
        r.add("accounts.base-url", () -> "http://127.0.0.1:" + ACCOUNTS.getAddress().getPort());
        r.add("webhooks.allow-private-targets", () -> "false");
        r.add("aws.sqs.endpoint", () -> "http://" + ELASTICMQ.getHost() + ":" + ELASTICMQ.getMappedPort(9324));
    }

    @Autowired
    protected JdbcClient jdbc;

    @LocalServerPort
    protected int port;

    /** Delivery rows are shared by every IT through the one database: leave none behind for a later worker. */
    @AfterEach
    void deleteDeliveries() {
        jdbc.sql("DELETE FROM webhook_deliveries").update();
    }

    protected static void stubAccount(UUID id, String type) {
        ACCOUNT_STUBS.put(id, new Stub(200, TEST_JSON.writeValueAsString(
                Map.of("accountId", id, "holderName", "Test", "type", type))));
    }

    protected static void stubAccountStatus(UUID id, int status, String body) {
        ACCOUNT_STUBS.put(id, new Stub(status, body));
    }

    protected static void publish(String key, String value) throws Exception {
        try (var p = new KafkaProducer<String, String>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class))) {
            p.send(new ProducerRecord<>("payments.events", key, value)).get();
        }
    }

    protected static void publish(EventEnvelope env) throws Exception {
        publish(env.aggregateId(), TEST_JSON.writeValueAsString(env));
    }

    protected static EventEnvelope event(String type, String key, Map<String, Object> payload) {
        return EventEnvelope.of(type, key, payload);
    }

    protected int notificationCount(UUID account) {
        return jdbc.sql("SELECT count(*) FROM notifications WHERE account_id = ?").param(account)
                .query(Integer.class).single();
    }

    protected List<String> notificationTypes(UUID account) {
        return jdbc.sql("SELECT type FROM notifications WHERE account_id = ? ORDER BY type").param(account)
                .query(String.class).list();
    }

    /**
     * Records on one partition are consumed in order: after a ChargeExpired with the same key has been
     * handled, everything published earlier under that key has been too.
     */
    protected void fence(String key) throws Exception {
        UUID probe = UUID.randomUUID();
        publish(event("ChargeExpired", key, Map.of("chargeId", UUID.randomUUID(), "merchantAccountId", probe,
                "amountCents", 1)));
        Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> notificationCount(probe) == 1);
    }

    protected record Http(int status, JsonNode body) {}

    protected Http put(String path, Object body) {
        return RestClient.create("http://localhost:" + port).put().uri(path).contentType(MediaType.APPLICATION_JSON)
                .body(TEST_JSON.writeValueAsString(body)).exchange((req, res) -> toHttp(res));
    }

    protected Http httpGet(String path) {
        return RestClient.create("http://localhost:" + port).get().uri(path).exchange((req, res) -> toHttp(res));
    }

    protected Http httpDelete(String path) {
        return RestClient.create("http://localhost:" + port).delete().uri(path).exchange((req, res) -> toHttp(res));
    }

    private static Http toHttp(ClientHttpResponse res) throws IOException {
        String s = new String(res.getBody().readAllBytes(), StandardCharsets.UTF_8);
        return new Http(res.getStatusCode().value(), s.isEmpty() ? null : TEST_JSON.readTree(s));
    }

    /** Reads a topic from the beginning until {@code expected} matching records arrived, then polls briefly for extras. */
    protected static List<ConsumerRecord<String, String>> read(
            String topic, Predicate<ConsumerRecord<String, String>> filter, int expected) {
        var out = new ArrayList<ConsumerRecord<String, String>>();
        try (var c = new KafkaConsumer<String, String>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID(),
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class))) {
            var parts = c.partitionsFor(topic).stream().map(p -> new TopicPartition(topic, p.partition())).toList();
            c.assign(parts);
            c.seekToBeginning(parts);
            long deadline = System.currentTimeMillis() + 20_000;
            while (out.size() < expected && System.currentTimeMillis() < deadline) {
                c.poll(Duration.ofMillis(300)).forEach(r -> { if (filter.test(r)) out.add(r); });
            }
            c.poll(Duration.ofMillis(500)).forEach(r -> { if (filter.test(r)) out.add(r); });
        }
        return out;
    }
}
