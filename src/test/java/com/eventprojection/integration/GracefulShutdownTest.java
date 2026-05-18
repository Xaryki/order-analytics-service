package com.eventprojection.integration;

import com.eventprojection.consumer.ConsumerLoop;
import com.eventprojection.degradation.DegradationController;
import com.eventprojection.deserializer.JacksonEventDeserializer;
import com.eventprojection.dispatcher.EventDispatcher;
import com.eventprojection.handler.OrderProjectionHandler;
import com.eventprojection.handler.ProjectionHandler;
import com.eventprojection.handler.UserStatsHandler;
import com.eventprojection.http.HttpApiServer;
import com.eventprojection.lifecycle.GracefulShutdown;
import com.eventprojection.metrics.AppMetrics;
import com.eventprojection.offset.PostgresOffsetStore;
import com.eventprojection.resilience.CircuitBreakerFactory;
import com.eventprojection.resilience.RetryPolicy;
import com.eventprojection.transaction.TransactionManager;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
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
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * ЛР 8: интеграционные тесты graceful shutdown.
 * <p>
 * Сценарии:
 * <ul>
 *   <li>shutdown во время активной обработки — текущая транзакция завершается,
 *       offset'ы консистентны, после рестарта обработка продолжается без потерь
 *       и дублей (exactly-once);</li>
 *   <li>shutdown при открытом circuit breaker — завершается без зависаний;</li>
 *   <li>shutdown HTTP API — после остановки сервер не отвечает на новые запросы;</li>
 *   <li>полный жизненный цикл — старт → нагрузка → shutdown → рестарт → витрина корректна.</li>
 * </ul>
 */
@Testcontainers
@Tag("integration")
class GracefulShutdownTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("test")
            .withUsername("test")
            .withPassword("test");

    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.0"));

    private HikariDataSource dataSource;

    @BeforeEach
    void setUp() throws Exception {
        dataSource = newDataSource();
        try (Connection conn = dataSource.getConnection(); Statement stmt = conn.createStatement()) {
            String sql = new String(
                    getClass().getResourceAsStream("/db/init.sql").readAllBytes(),
                    StandardCharsets.UTF_8);
            stmt.execute(sql);
            stmt.execute("DELETE FROM orders_projection");
            stmt.execute("DELETE FROM user_stats");
            stmt.execute("DELETE FROM consumer_offsets");
        }
    }

    @AfterEach
    void tearDown() {
        if (dataSource != null && !dataSource.isClosed()) {
            dataSource.close();
        }
    }

    @Test
    void shutdownDuringProcessingPreservesExactlyOnce() throws Exception {
        String topic = "shutdown-topic-" + System.nanoTime();
        String groupId = "shutdown-test-" + System.nanoTime();
        int totalEvents = 50;

        // Phase 1: produce events
        try (KafkaProducer<String, String> producer = createProducer()) {
            for (int i = 1; i <= totalEvents; i++) {
                producer.send(new ProducerRecord<>(topic, "k",
                        "{\"type\":\"OrderCreated\",\"orderId\":\"SD-" + i + "\"," +
                                "\"userId\":\"U-SD\"," +
                                "\"timestamp\":\"2024-01-01T10:" + String.format("%02d", i % 60) + ":00Z\"}"));
            }
            producer.flush();
        }

        // Phase 2: start consumer, let it process a few records, then shutdown mid-flight.
        Pipeline pipeline = startPipeline(topic, groupId);
        Thread.sleep(800); // give it some time to begin processing

        long beforeShutdown = System.currentTimeMillis();
        pipeline.shutdown.shutdown();
        long elapsed = System.currentTimeMillis() - beforeShutdown;
        assertThat(elapsed).isLessThan(30_000);
        assertThat(pipeline.consumerThread.isAlive()).isFalse();

        // Pool был закрыт shutdown'ом — пересоздаём, чтобы прочитать состояние БД.
        dataSource = newDataSource();
        int processedBefore = rowCount("orders_projection");

        // Phase 3: restart and process the rest — exactly-once must hold.
        Pipeline restarted = startPipeline(topic, groupId);
        try {
            assertWithRetry(() -> assertThat(rowCount("orders_projection")).isEqualTo(totalEvents),
                    60, 500);
            // No duplicates: уникальных order_id ровно столько же, сколько строк.
            try (Connection conn = dataSource.getConnection();
                 Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery(
                         "SELECT COUNT(DISTINCT order_id) FROM orders_projection")) {
                rs.next();
                assertThat(rs.getInt(1)).isEqualTo(totalEvents);
            }
        } finally {
            restarted.shutdown.shutdown();
        }

        assertThat(processedBefore).isLessThanOrEqualTo(totalEvents);
    }

    @Test
    void shutdownWithCircuitBreakerOpenCompletesQuickly() throws Exception {
        String topic = "cb-shutdown-topic-" + System.nanoTime();
        String groupId = "cb-shutdown-test-" + System.nanoTime();

        // Запускаем pipeline, форсируем CB OPEN — consumer должен встать на паузу,
        // но shutdown обязан завершиться без зависаний.
        Pipeline pipeline = startPipeline(topic, groupId);
        pipeline.circuitBreaker.transitionToOpenState();

        Thread.sleep(500);

        long before = System.currentTimeMillis();
        pipeline.shutdown.shutdown();
        long elapsed = System.currentTimeMillis() - before;

        assertThat(elapsed).isLessThan(10_000);
        assertThat(pipeline.consumerThread.isAlive()).isFalse();
        assertThat(pipeline.dataSource.isClosed()).isTrue();
    }

    @Test
    void httpServerShouldStopAcceptingRequestsAfterShutdown() throws Exception {
        String topic = "http-shutdown-topic-" + System.nanoTime();
        String groupId = "http-shutdown-test-" + System.nanoTime();

        Pipeline pipeline = startPipeline(topic, groupId);
        HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(1)).build();
        String baseUrl = "http://localhost:" + pipeline.httpServer.port();

        // До shutdown эндпоинт доступен.
        HttpResponse<String> ok = client.send(
                HttpRequest.newBuilder(URI.create(baseUrl + "/health")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(ok.statusCode()).isEqualTo(200);

        pipeline.shutdown.shutdown();

        // После shutdown — порт закрыт, соединение должно упасть.
        assertThat(catchSilently(() -> client.send(
                HttpRequest.newBuilder(URI.create(baseUrl + "/health"))
                        .timeout(Duration.ofSeconds(1))
                        .GET()
                        .build(),
                HttpResponse.BodyHandlers.ofString()))).isNotNull();
    }

    @Test
    void idempotentShutdownIsSafe() throws Exception {
        String topic = "idem-shutdown-topic-" + System.nanoTime();
        String groupId = "idem-shutdown-test-" + System.nanoTime();
        Pipeline pipeline = startPipeline(topic, groupId);

        pipeline.shutdown.shutdown();
        pipeline.shutdown.shutdown(); // повторный вызов — должен быть no-op
        pipeline.shutdown.shutdown();

        assertThat(pipeline.consumerThread.isAlive()).isFalse();
        assertThat(pipeline.dataSource.isClosed()).isTrue();
    }

    private Pipeline startPipeline(String topic, String groupId) throws Exception {
        AppMetrics metrics = new AppMetrics();
        metrics.bindDataSource(dataSource);
        CircuitBreaker cb = CircuitBreakerFactory.disabled("shutdown-test");
        metrics.bindCircuitBreaker(cb);
        DegradationController degradationController = new DegradationController(
                metrics::consumerLag, dataSource,
                Long.MAX_VALUE / 4, Long.MAX_VALUE / 2, Long.MAX_VALUE, 5);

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
                cb,
                metrics,
                degradationController
        );

        KafkaConsumer<String, String> consumer = createConsumer(groupId);
        ConsumerLoop loop = new ConsumerLoop(consumer, dispatcher, offsetStore, topic);
        Thread consumerThread = new Thread(loop, "shutdown-consumer");
        consumerThread.start();

        HttpApiServer httpServer = new HttpApiServer(0, dataSource, metrics);
        httpServer.start();

        GracefulShutdown shutdown = new GracefulShutdown(
                loop, consumerThread, httpServer, dataSource,
                Duration.ofSeconds(15), 3);

        return new Pipeline(loop, consumerThread, httpServer, dataSource, cb, shutdown);
    }

    private record Pipeline(ConsumerLoop consumerLoop,
                            Thread consumerThread,
                            HttpApiServer httpServer,
                            HikariDataSource dataSource,
                            CircuitBreaker circuitBreaker,
                            GracefulShutdown shutdown) {
    }

    private HikariDataSource newDataSource() {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(postgres.getJdbcUrl());
        config.setUsername(postgres.getUsername());
        config.setPassword(postgres.getPassword());
        config.setMaximumPoolSize(10);
        return new HikariDataSource(config);
    }

    private int rowCount(String table) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM " + table)) {
            rs.next();
            return rs.getInt(1);
        }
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

    private static Throwable catchSilently(ThrowingSupplier<?> action) {
        try {
            action.get();
            return null;
        } catch (Throwable t) {
            return t;
        }
    }

    @FunctionalInterface
    interface ThrowingRunnable {
        void run() throws Exception;
    }

    @FunctionalInterface
    interface ThrowingSupplier<T> {
        T get() throws Exception;
    }
}
