package com.eventprojection.integration;

import com.eventprojection.consumer.ConsumerLoop;
import com.eventprojection.deserializer.JacksonEventDeserializer;
import com.eventprojection.dispatcher.EventDispatcher;
import com.eventprojection.handler.OrderProjectionHandler;
import com.eventprojection.handler.ProjectionHandler;
import com.eventprojection.handler.UserStatsHandler;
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

import javax.sql.DataSource;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.logging.Logger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Интеграционные тесты ЛР 4: устойчивость к сбоям PostgreSQL.
 * <p>
 * Используется {@link FailableDataSource} — обёртка над реальным HikariDataSource,
 * умеющая «отключать» БД (бросать SQLException на getConnection). Так
 * проверяется реакция retry + circuit breaker без необходимости останавливать
 * PostgreSQL-контейнер: данные после восстановления остаются целыми.
 */
@Testcontainers
@Tag("integration")
class CircuitBreakerIntegrationTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("test")
            .withUsername("test")
            .withPassword("test");

    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.0"));

    private HikariDataSource hikari;
    private FailableDataSource failable;

    @BeforeEach
    void setUp() throws Exception {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(postgres.getJdbcUrl());
        config.setUsername(postgres.getUsername());
        config.setPassword(postgres.getPassword());
        config.setMaximumPoolSize(5);
        hikari = new HikariDataSource(config);

        String sql = new String(
                getClass().getResourceAsStream("/db/init.sql").readAllBytes(),
                StandardCharsets.UTF_8);
        try (Connection conn = hikari.getConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute(sql);
            stmt.execute("DELETE FROM orders_projection");
            stmt.execute("DELETE FROM user_stats");
            stmt.execute("DELETE FROM consumer_offsets");
        }

        failable = new FailableDataSource(hikari);
    }

    @AfterEach
    void tearDown() {
        if (hikari != null) hikari.close();
    }

    @Test
    void circuitBreakerOpensOnDbOutageAndClosesAfterRecovery() throws Exception {
        String topic = "cb-topic-" + System.nanoTime();
        String groupId = "cb-test-" + System.nanoTime();

        // CB с агрессивными порогами: быстро открывается и быстро тестирует восстановление.
        CircuitBreaker cb = CircuitBreakerFactory.create(
                "db-test",
                50.0f,
                4,
                2,
                Duration.ofSeconds(2),
                2
        );
        RetryPolicy retry = new RetryPolicy(2, 50, 2.0, 200);

        ConsumerLoop loop = startLoop(topic, groupId, retry, cb);
        Thread loopThread = new Thread(loop, "cb-consumer");
        loopThread.start();

        try (KafkaProducer<String, String> producer = createProducer()) {
            // Фаза 1: БД работает — 2 события успешно обрабатываются.
            sendOrderCreated(producer, topic, "BEFORE-1");
            sendOrderCreated(producer, topic, "BEFORE-2");

            assertWithRetry(() -> assertThat(rowCount("orders_projection")).isEqualTo(2), 30, 500);
            assertThat(cb.getState()).isEqualTo(CircuitBreaker.State.CLOSED);

            // Фаза 2: «выключаем» БД и шлём ещё 3 события.
            failable.setFailing(true);
            sendOrderCreated(producer, topic, "DURING-1");
            sendOrderCreated(producer, topic, "DURING-2");
            sendOrderCreated(producer, topic, "DURING-3");

            // CB должен открыться после нескольких неудач.
            assertWithRetry(() -> assertThat(cb.getState())
                    .isIn(CircuitBreaker.State.OPEN, CircuitBreaker.State.FORCED_OPEN), 30, 200);

            // Во время outage витрина не должна расти.
            Thread.sleep(500);
            assertThat(rowCount("orders_projection")).isEqualTo(2);

            // Фаза 3: «включаем» БД обратно.
            failable.setFailing(false);

            // CB сам перейдёт в HALF_OPEN после waitDurationInOpenState и затем в CLOSED.
            // Все события из фазы 2 должны быть обработаны (без потерь).
            assertWithRetry(() -> assertThat(rowCount("orders_projection")).isEqualTo(5), 60, 500);
            assertWithRetry(() -> assertThat(cb.getState()).isEqualTo(CircuitBreaker.State.CLOSED), 30, 200);
        } finally {
            loop.shutdown();
            loopThread.join(10_000);
        }
    }

    private ConsumerLoop startLoop(String topic, String groupId,
                                   RetryPolicy retry, CircuitBreaker cb) {
        List<ProjectionHandler> handlers = List.of(
                new OrderProjectionHandler(),
                new UserStatsHandler()
        );
        PostgresOffsetStore offsetStore = new PostgresOffsetStore(failable);
        TransactionManager txManager = new TransactionManager(failable);
        EventDispatcher dispatcher = new EventDispatcher(
                new JacksonEventDeserializer(),
                handlers,
                txManager,
                offsetStore,
                retry,
                cb
        );

        KafkaConsumer<String, String> consumer = createConsumer(groupId);
        return new ConsumerLoop(consumer, dispatcher, offsetStore, topic);
    }

    private int rowCount(String table) throws SQLException {
        try (Connection conn = hikari.getConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM " + table)) {
            rs.next();
            return rs.getInt(1);
        }
    }

    private void sendOrderCreated(KafkaProducer<String, String> producer, String topic, String orderId)
            throws Exception {
        String event = String.format(
                "{\"type\":\"OrderCreated\",\"orderId\":\"%s\",\"userId\":\"U1\"," +
                        "\"timestamp\":\"2024-01-01T10:00:00Z\"}", orderId);
        producer.send(new ProducerRecord<>(topic, event)).get();
        producer.flush();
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

    /**
     * Обёртка над DataSource с переключателем «БД недоступна».
     * Когда failing=true — getConnection бросает SQLException.
     */
    static class FailableDataSource implements DataSource {
        private final DataSource delegate;
        private volatile boolean failing = false;

        FailableDataSource(DataSource delegate) {
            this.delegate = delegate;
        }

        void setFailing(boolean failing) {
            this.failing = failing;
        }

        @Override
        public Connection getConnection() throws SQLException {
            if (failing) {
                throw new SQLException("Simulated DB outage");
            }
            return delegate.getConnection();
        }

        @Override
        public Connection getConnection(String username, String password) throws SQLException {
            if (failing) {
                throw new SQLException("Simulated DB outage");
            }
            return delegate.getConnection(username, password);
        }

        @Override public PrintWriter getLogWriter() throws SQLException { return delegate.getLogWriter(); }
        @Override public void setLogWriter(PrintWriter out) throws SQLException { delegate.setLogWriter(out); }
        @Override public void setLoginTimeout(int seconds) throws SQLException { delegate.setLoginTimeout(seconds); }
        @Override public int getLoginTimeout() throws SQLException { return delegate.getLoginTimeout(); }
        @Override public Logger getParentLogger() throws SQLFeatureNotSupportedException { return delegate.getParentLogger(); }
        @Override public <T> T unwrap(Class<T> iface) throws SQLException { return delegate.unwrap(iface); }
        @Override public boolean isWrapperFor(Class<?> iface) throws SQLException { return delegate.isWrapperFor(iface); }
    }
}
