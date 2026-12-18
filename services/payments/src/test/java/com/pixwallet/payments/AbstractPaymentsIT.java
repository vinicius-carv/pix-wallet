package com.pixwallet.payments;

import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import java.nio.charset.StandardCharsets;
import com.pixwallet.messaging.EventEnvelope;
import com.pixwallet.payments.saga.FraudStub;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.MediaType;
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
@SpringBootTest(classes = {PaymentsApplication.class, TestClockConfig.class, FraudStub.class}, properties = "spring.config.name=payments,application", webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
public abstract class AbstractPaymentsIT {

    protected static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:17");
    protected static final GenericContainer<?> REDIS = new GenericContainer<>("redis:7").withExposedPorts(6379);
    protected static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.9.1");
    /** Stands in for the accounts service (PIX key resolution). */
    protected static final WireMockServer ACCOUNTS = new WireMockServer(WireMockConfiguration.options().dynamicPort());

    protected static final JsonMapper TEST_JSON = JsonMapper.builder().build();

    static {
        POSTGRES.start();
        REDIS.start();
        KAFKA.start();
        ACCOUNTS.start();
    }

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        r.add("spring.datasource.username", POSTGRES::getUsername);
        r.add("spring.datasource.password", POSTGRES::getPassword);
        r.add("spring.data.redis.host", REDIS::getHost);
        r.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
        r.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        r.add("outbox.relay.interval", () -> "100ms");
        r.add("accounts.base-url", ACCOUNTS::baseUrl);
        r.add("saga.retry-after", () -> "200ms");
        r.add("saga.max-attempts", () -> "3");
        // tests that move the clock run expiry explicitly via ChargeExpiryJob.runOnce()
        r.add("charges.expiry.enabled", () -> "false");
    }

    /** Daytime (12:00 in Sao Paulo): no night limit unless a test moves the clock. */
    protected static final Instant DAYTIME = Instant.parse("2026-12-17T15:00:00Z");

    @Autowired
    protected MutableClock clock;

    @Autowired
    protected JdbcClient itJdbc;

    @BeforeEach
    void resetClock() {
        clock.set(DAYTIME);
    }

    @AfterEach
    void resetFraudStub() {
        FraudStub.reset();
    }

    /** Ledger replies are ignored while a saga is FRAUD_PENDING: wait until the saga asked the ledger. */
    protected void awaitPosted(UUID sagaId) {
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(15)).until(() -> !"FRAUD_PENDING".equals(
                itJdbc.sql("SELECT status FROM transfers WHERE id = ?").param(sagaId).query(String.class).single()));
    }

    /** Makes accounts report {@code accountId} as an existing PERSON account. */
    protected static void stubAccount(UUID accountId) {
        stubAccount(accountId, "PERSON");
    }

    protected static void stubAccount(UUID accountId, String type) {
        stubAccount(accountId, type, "Test");
    }

    protected static void stubAccount(UUID accountId, String type, String holderName) {
        ACCOUNTS.stubFor(com.github.tomakehurst.wiremock.client.WireMock.get(
                        com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo("/accounts/" + accountId))
                .willReturn(com.github.tomakehurst.wiremock.client.WireMock.okJson(
                        TEST_JSON.writeValueAsString(Map.of("accountId", accountId, "holderName", holderName, "type", type)))));
    }

    /** Plays the ledger: publishes a reply on ledger.events. */
    protected static void publish(EventEnvelope env) throws Exception {
        try (var p = new KafkaProducer<String, String>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class))) {
            p.send(new ProducerRecord<>("ledger.events", env.aggregateId(), TEST_JSON.writeValueAsString(env))).get();
        }
    }

    @LocalServerPort
    protected int port;

    protected record Http(int status, JsonNode body) {}

    /** POST with an optional Idempotency-Key; never throws on 4xx/5xx. */
    protected Http post(String path, String idempotencyKey, Object body) {
        var spec = RestClient.create("http://localhost:" + port).post().uri(path)
                .contentType(MediaType.APPLICATION_JSON).body(TEST_JSON.writeValueAsString(body));
        if (idempotencyKey != null) spec = spec.header("Idempotency-Key", idempotencyKey);
        return spec.exchange((req, res) -> toHttp(res.getStatusCode().value(), res.getBody().readAllBytes()));
    }

    protected Http httpGet(String path) {
        return RestClient.create("http://localhost:" + port).get().uri(path)
                .exchange((req, res) -> toHttp(res.getStatusCode().value(), res.getBody().readAllBytes()));
    }

    protected static Http toHttp(int status, byte[] body) {
        String s = new String(body, StandardCharsets.UTF_8);
        return new Http(status, s.isEmpty() ? null : TEST_JSON.readTree(s));
    }

    /**
     * Reads a topic from the beginning (manual assignment, no group rebalance) until {@code expected}
     * matching records arrived, then polls briefly to catch unexpected extras.
     */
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
            long deadline = System.currentTimeMillis() + 15_000;
            while (out.size() < expected && System.currentTimeMillis() < deadline) {
                c.poll(Duration.ofMillis(300)).forEach(r -> { if (filter.test(r)) out.add(r); });
            }
            c.poll(Duration.ofMillis(500)).forEach(r -> { if (filter.test(r)) out.add(r); });
        }
        return out;
    }

    protected static JsonNode json(ConsumerRecord<String, String> r) {
        return TEST_JSON.readTree(r.value());
    }

    /** Matches an envelope of the given type whose payload sagaId or transferId equals {@code id}. */
    protected static Predicate<ConsumerRecord<String, String>> ofType(String type, Object id) {
        String s = id.toString();
        return r -> {
            JsonNode n = TEST_JSON.readTree(r.value());
            return type.equals(n.path("type").asString())
                    && (s.equals(n.path("payload").path("sagaId").asString())
                        || s.equals(n.path("payload").path("transferId").asString()));
        };
    }
}
