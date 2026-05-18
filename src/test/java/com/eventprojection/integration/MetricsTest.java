package com.eventprojection.integration;

import com.eventprojection.consumer.ConsumerLoop;
import com.eventprojection.deserializer.JacksonEventDeserializer;
import com.eventprojection.dispatcher.EventDispatcher;
import com.eventprojection.handler.OrderProjectionHandler;
import com.eventprojection.handler.ProjectionHandler;
import com.eventprojection.handler.UserStatsHandler;
import com.eventprojection.http.HttpApiServer;
import com.eventprojection.metrics.AppMetrics;
import com.eventprojection.offset.PostgresOffsetStore;
import com.eventprojection.resilience.CircuitBreakerFactory;
import com.eventprojection.resilience.RetryPolicy;
import com.eventprojection.transaction.TransactionManager;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * ЛР 6: интеграционные тесты мониторинга.
 * <p>
 * Проверяется, что:
 * <ul>
 *   <li>счётчики событий обновляются в Micrometer;</li>
 *   <li>{@code GET /metrics} возвращает текст в формате Prometheus
 *       с непустыми значениями метрик;</li>
 *   <li>{@code GET /health} отдаёт детальный статус (DB up, pool usage,
 *       consumer lag);</li>
 *   <li>poison pill событие учитывается в {@code events.poison_pill}.</li>
 * </ul>
 */
@Testcontainers
@Tag("integration")
class MetricsTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("test")
            .withUsername("test")
            .withPassword("test");

    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.0"));

    private HikariDataSource dataSource;
    private AppMetrics metrics;
    private ConsumerLoop consumerLoop;
    private Thread consumerThread;
    private HttpApiServer httpServer;
    private HttpClient httpClient;
    private String baseUrl;

    @BeforeEach
    void setUp() throws Exception {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(postgres.getJdbcUrl());
        config.setUsername(postgres.getUsername());
        config.setPassword(postgres.getPassword());
        config.setMaximumPoolSize(10);
        dataSource = new HikariDataSource(config);

        String sql = new String(
                getClass().getResourceAsStream("/db/init.sql").readAllBytes(),
                StandardCharsets.UTF_8);
        try (Connection conn = dataSource.getConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute(sql);
            stmt.execute("DELETE FROM orders_projection");
            stmt.execute("DELETE FROM user_stats");
            stmt.execute("DELETE FROM consumer_offsets");
        }

        metrics = new AppMetrics();
        metrics.bindDataSource(dataSource);
        metrics.bindCircuitBreaker(CircuitBreakerFactory.disabled("metrics-test"));

        httpServer = new HttpApiServer(0, dataSource, metrics);
        httpServer.start();
        baseUrl = "http://localhost:" + httpServer.port();
        httpClient = HttpClient.newHttpClient();
    }

    @AfterEach
    void tearDown() throws Exception {
        if (consumerLoop != null) consumerLoop.shutdown();
        if (consumerThread != null) consumerThread.join(10_000);
        if (httpServer != null) httpServer.stop(0);
        if (dataSource != null) dataSource.close();
    }

    @Test
    void shouldIncrementCountersAndExposePrometheusMetrics() throws Exception {
        String topic = "metrics-topic-" + System.nanoTime();
        int eventsToSend = 50;

        startConsumer(topic, "metrics-test-" + System.nanoTime());

        try (KafkaProducer<String, String> producer = createProducer()) {
            for (int i = 1; i <= eventsToSend; i++) {
                String event = String.format(
                        "{\"type\":\"OrderCreated\",\"orderId\":\"M-%d\",\"userId\":\"U-M\"," +
                                "\"timestamp\":\"2024-01-01T10:%02d:00Z\"}", i, i % 60);
                producer.send(new ProducerRecord<>(topic, "M-" + i, event));
            }
            producer.flush();
        }

        // Ждём, пока все события обработаны.
        assertWithRetry(() -> {
            try (Connection conn = dataSource.getConnection();
                 Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM orders_projection")) {
                rs.next();
                assertThat(rs.getInt(1)).isEqualTo(eventsToSend);
            }
        }, 60, 500);

        // Проверяем micrometer-счётчики напрямую
        assertThat(metrics.eventsConsumed().count()).isEqualTo(eventsToSend);
        assertThat(metrics.eventsProcessed().count()).isEqualTo(eventsToSend);
        assertThat(metrics.eventsFailed().count()).isZero();
        assertThat(metrics.eventsPoisonPill().count()).isZero();
        assertThat(metrics.projectionLatency().count()).isEqualTo(eventsToSend);

        // GET /metrics должен отдать формат Prometheus с обновлёнными значениями.
        HttpResponse<String> resp = get("/metrics");
        assertThat(resp.statusCode()).isEqualTo(200);
        assertThat(resp.headers().firstValue("Content-Type").orElse(""))
                .contains("text/plain");
        String body = resp.body();
        assertThat(body).contains("events_consumed_total " + eventsToSend + ".0");
        assertThat(body).contains("events_processed_total " + eventsToSend + ".0");
        assertThat(body).contains("projection_latency_seconds");
        assertThat(body).contains("db_active_connections");
        assertThat(body).contains("circuit_breaker_state");
    }

    @Test
    void shouldCountPoisonPillEvents() throws Exception {
        String topic = "poison-topic-" + System.nanoTime();
        startConsumer(topic, "poison-test-" + System.nanoTime());

        try (KafkaProducer<String, String> producer = createProducer()) {
            producer.send(new ProducerRecord<>(topic, "k", "this is not json")).get();
            producer.send(new ProducerRecord<>(topic, "k",
                    "{\"type\":\"OrderCreated\",\"orderId\":\"P-1\",\"userId\":\"U\"," +
                            "\"timestamp\":\"2024-01-01T10:00:00Z\"}")).get();
            producer.flush();
        }

        assertWithRetry(() -> assertThat(metrics.eventsPoisonPill().count()).isEqualTo(1), 60, 500);
        assertWithRetry(() -> assertThat(metrics.eventsProcessed().count()).isEqualTo(1), 60, 500);
    }

    @Test
    void healthEndpointShouldReportDetails() throws Exception {
        HttpResponse<String> resp = get("/health");
        assertThat(resp.statusCode()).isEqualTo(200);

        JsonNode body = MAPPER.readTree(resp.body());
        assertThat(body.get("status").asText()).isEqualTo("healthy");
        assertThat(body.get("database").asText()).isEqualTo("up");
        assertThat(body.has("pool")).isTrue();
        assertThat(body.get("pool").get("max").asInt()).isEqualTo(10);
        assertThat(body.has("consumerLag")).isTrue();
    }

    private void startConsumer(String topic, String groupId) {
        List<ProjectionHandler> handlers = List.of(
                new OrderProjectionHandler(),
                new UserStatsHandler()
        );
        PostgresOffsetStore offsetStore = new PostgresOffsetStore(dataSource);
        TransactionManager txManager = new TransactionManager(dataSource);
        EventDispatcher dispatcher = new EventDispatcher(
                new JacksonEventDeserializer(),
                handlers,
                txManager,
                offsetStore,
                RetryPolicy.noRetry(),
                CircuitBreakerFactory.disabled("metrics-test"),
                metrics
        );
        KafkaConsumer<String, String> consumer = createConsumer(groupId);
        consumerLoop = new ConsumerLoop(consumer, dispatcher, offsetStore, topic);
        consumerThread = new Thread(consumerLoop, "metrics-consumer");
        consumerThread.start();
    }

    private HttpResponse<String> get(String path) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create(baseUrl + path))
                .timeout(Duration.ofSeconds(5)).GET().build();
        return httpClient.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    private KafkaConsumer<String, String> createConsumer(String groupId) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        return new KafkaConsumer<>(props);
    }

    private KafkaProducer<String, String> createProducer() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        return new KafkaProducer<>(props);
    }

    private void assertWithRetry(ThrowingRunnable assertion, int maxAttempts, long delayMs) throws Exception {
        Throwable last = null;
        for (int i = 0; i < maxAttempts; i++) {
            try {
                assertion.run();
                return;
            } catch (Throwable t) {
                last = t;
                Thread.sleep(delayMs);
            }
        }
        throw new AssertionError("Assertion failed after " + maxAttempts + " attempts", last);
    }

    @FunctionalInterface
    interface ThrowingRunnable {
        void run() throws Exception;
    }
}
