package com.pixwallet.system;

import com.pixwallet.accounts.AccountsApplication;
import com.pixwallet.ledger.LedgerApplication;
import com.pixwallet.notifications.NotificationsApplication;
import com.pixwallet.payments.PaymentsApplication;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.images.builder.ImageFromDockerfile;
import org.testcontainers.utility.MountableFile;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * The whole slice in one JVM: one Postgres (databases accounts, payments, ledger, fraud, notifications), one Kafka, one Redis,
 * one ElasticMQ, the C# fraud service in a container, and the four Spring Boot apps on random ports. Containers are JVM singletons reaped by Ryuk.
 */
public final class SystemHarness {

    public enum Service { ACCOUNTS, PAYMENTS, LEDGER, NOTIFICATIONS }

    public record Http(int status, JsonNode body) {}

    public static final JsonMapper JSON = JsonMapper.builder().build();

    /** Lets the fraud container reach Postgres and Kafka by name; the Spring apps use the mapped host ports. */
    static final Network NET = Network.newNetwork();
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:17")
            .withNetwork(NET).withNetworkAliases("postgres")
            .withUsername("pix").withPassword("pix")
            .withCopyFileToContainer(MountableFile.forHostPath("../../infra/postgres/init.sql"),
                    "/docker-entrypoint-initdb.d/init.sql");
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.9.1")
            .withNetwork(NET).withNetworkAliases("kafka").withListener("kafka:19092");
    static final GenericContainer<?> REDIS = new GenericContainer<>("redis:7").withExposedPorts(6379);
    static final GenericContainer<?> ELASTICMQ =
            new GenericContainer<>("softwaremill/elasticmq-native:1.6.16").withExposedPorts(9324);
    // fixed name and no delete-on-exit: reruns reuse the image layers (the first build is slow)
    static final GenericContainer<?> FRAUD = new GenericContainer<>(
            new ImageFromDockerfile("pix-fraud-it", false).withFileFromPath(".", Path.of("../../services/fraud")))
            .withNetwork(NET)
            .withEnv("ConnectionStrings__Fraud", "Host=postgres;Port=5432;Database=fraud;Username=pix;Password=pix")
            .withEnv("Kafka__BootstrapServers", "kafka:19092")
            .withEnv("Fraud__MaxAmountCents", "5000000")
            // raised so slice 1's 100 concurrent transfers stay valid
            .withEnv("Fraud__VelocityMaxPerMinute", "100000")
            .withEnv("Fraud__VelocityWarnPerMinute", "100000");

    private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private static final Map<Service, ConfigurableApplicationContext> RUNNING = new EnumMap<>(Service.class);

    static {
        POSTGRES.start();
        KAFKA.start();
        REDIS.start();
        ELASTICMQ.start();
        FRAUD.start();
        start(Service.ACCOUNTS);
        start(Service.LEDGER);
        start(Service.PAYMENTS);
        start(Service.NOTIFICATIONS);
    }

    private SystemHarness() {}

    public static synchronized void start(Service s, String... extraProps) {
        if (RUNNING.containsKey(s)) throw new IllegalStateException(s + " already running");
        String db = s.name().toLowerCase();
        var props = new ArrayList<>(List.of(
                "spring.config.name=" + db,
                "server.port=0",
                "spring.datasource.url=" + "jdbc:postgresql://" + POSTGRES.getHost() + ":" + POSTGRES.getMappedPort(5432) + "/" + db,
                "spring.datasource.username=pix",
                "spring.datasource.password=pix",
                "spring.datasource.hikari.maximum-pool-size=20",
                "spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
                "spring.data.redis.host=" + REDIS.getHost(),
                "spring.data.redis.port=" + REDIS.getMappedPort(6379),
                "outbox.relay.interval=100ms",
                "saga.retry-after=1s",
                "saga.max-attempts=3"));
        Class<?> main = switch (s) {
            // every service jar is on this classpath; accounts has no outbox tables, so keep the library out of it
            case ACCOUNTS -> {
                props.add("spring.autoconfigure.exclude=com.pixwallet.messaging.MessagingAutoConfiguration");
                yield AccountsApplication.class;
            }
            case LEDGER -> LedgerApplication.class;
            case PAYMENTS -> {
                props.add("accounts.base-url=" + baseUrl(Service.ACCOUNTS));
                // slice 1 tests reserve before the ledger answers: keep the night limit out of their way at any hour
                props.add("night-limit.cents=10000000000");
                yield PaymentsApplication.class;
            }
            case NOTIFICATIONS -> {
                props.add("accounts.base-url=" + baseUrl(Service.ACCOUNTS));
                props.add("aws.sqs.endpoint=http://" + ELASTICMQ.getHost() + ":" + ELASTICMQ.getMappedPort(9324));
                props.add("webhooks.allow-private-targets=true"); // the stub receiver is on localhost
                props.add("webhooks.backoff-base=200ms");
                yield NotificationsApplication.class;
            }
        };
        props.addAll(List.of(extraProps));
        // command-line args: they outrank the service's own yml (builder properties would not)
        RUNNING.put(s, new SpringApplicationBuilder(main).run(props.stream().map(p -> "--" + p).toArray(String[]::new)));
    }

    public static synchronized void stop(Service s) {
        var ctx = RUNNING.remove(s);
        if (ctx == null) throw new IllegalStateException(s + " not running");
        ctx.close();
    }

    public static synchronized void ensureRunning(Service s) {
        if (!RUNNING.containsKey(s)) start(s);
    }

    public static synchronized <T> T bean(Service s, Class<T> type) {
        return RUNNING.get(s).getBean(type);
    }

    /** Freezes the broker process: its port stays mapped and client connections hang until {@link #unpauseKafka()}. */
    public static void pauseKafka() {
        DockerClientFactory.instance().client().pauseContainerCmd(KAFKA.getContainerId()).exec();
    }

    /** Idempotent: a no-op when the broker is not frozen. */
    public static void unpauseKafka() {
        var docker = DockerClientFactory.instance().client();
        if (Boolean.TRUE.equals(docker.inspectContainerCmd(KAFKA.getContainerId()).exec().getState().getPaused())) {
            docker.unpauseContainerCmd(KAFKA.getContainerId()).exec();
        }
    }

    /** Stops the fraud container: the saga gets no verdict. */
    public static void stopFraud() {
        DockerClientFactory.instance().client().stopContainerCmd(FRAUD.getContainerId()).exec();
    }

    /** Idempotent: a no-op when the container is running. */
    public static void startFraud() {
        var docker = DockerClientFactory.instance().client();
        if (!Boolean.TRUE.equals(docker.inspectContainerCmd(FRAUD.getContainerId()).exec().getState().getRunning())) {
            docker.startContainerCmd(FRAUD.getContainerId()).exec();
        }
    }

    public static Client accounts() { return new Client(Service.ACCOUNTS); }

    public static Client payments() { return new Client(Service.PAYMENTS); }

    public static Client ledger() { return new Client(Service.LEDGER); }

    public static Client notifications() { return new Client(Service.NOTIFICATIONS); }

    // ---- charge helpers ----

    /** Creates a MERCHANT account with a random valid CNPJ and returns its id. */
    public static String createMerchant(String name) {
        Http r = accounts().post("/accounts", Map.of("holderName", name, "type", "MERCHANT", "cnpj", cnpj()));
        if (r.status() != 201) throw new IllegalStateException("create merchant: " + r.body());
        return r.body().path("accountId").asString();
    }

    public static Http createCharge(String merchantId, long cents) {
        return payments().post("/charges", UUID.randomUUID().toString(),
                Map.of("merchantAccountId", merchantId, "amountCents", cents, "description", "system test"));
    }

    public static Http pay(String payerId, String brCode) {
        return payments().post("/charge-payments", UUID.randomUUID().toString(),
                Map.of("payerAccountId", payerId, "brCode", brCode));
    }

    public static Http refund(String chargeId, long cents) {
        return payments().post("/charges/" + chargeId + "/refunds", UUID.randomUUID().toString(),
                Map.of("amountCents", cents));
    }

    public static String chargeStatus(String chargeId) {
        return payments().get("/charges/" + chargeId).body().path("status").asString();
    }

    /** Random valid CNPJ: 8 random digits, branch 0001, then the two check digits. */
    public static String cnpj() {
        String base = String.format("%08d", ThreadLocalRandom.current().nextInt(100_000_000)) + "0001";
        int d1 = cnpjDigit(base, new int[] {5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2});
        int d2 = cnpjDigit(base + d1, new int[] {6, 5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2});
        return base + d1 + d2;
    }

    private static int cnpjDigit(String digits, int[] weights) {
        int sum = 0;
        for (int i = 0; i < weights.length; i++) sum += (digits.charAt(i) - '0') * weights[i];
        int r = sum % 11;
        return r < 2 ? 0 : 11 - r;
    }

    private static synchronized String baseUrl(Service s) {
        var ctx = RUNNING.get(s);
        if (ctx == null) throw new IllegalStateException(s + " not running");
        return "http://localhost:" + ctx.getEnvironment().getProperty("local.server.port");
    }

    /** Thin HTTP client; never throws on 4xx/5xx. */
    public record Client(Service service) {

        public Http get(String path) {
            return send(HttpRequest.newBuilder(uri(path)).GET());
        }

        public Http put(String path, Object body) {
            return send(HttpRequest.newBuilder(uri(path)).header("Content-Type", "application/json")
                    .PUT(HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(body))));
        }

        public Http post(String path, Object body) {
            return post(path, null, body);
        }

        public Http post(String path, String idempotencyKey, Object body) {
            var b = HttpRequest.newBuilder(uri(path)).header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(body)));
            if (idempotencyKey != null) b.header("Idempotency-Key", idempotencyKey);
            return send(b);
        }

        private URI uri(String path) {
            return URI.create(baseUrl(service) + path);
        }

        private static Http send(HttpRequest.Builder b) {
            try {
                var res = HTTP.send(b.timeout(Duration.ofSeconds(30)).build(), HttpResponse.BodyHandlers.ofString());
                return new Http(res.statusCode(), res.body().isEmpty() ? null : JSON.readTree(res.body()));
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }
    }
}
