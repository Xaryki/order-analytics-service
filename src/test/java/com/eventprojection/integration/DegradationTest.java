package com.eventprojection.integration;

import com.eventprojection.consumer.ConsumerLoop;
import com.eventprojection.degradation.DegradationController;
import com.eventprojection.degradation.DegradationMode;
import com.eventprojection.deserializer.JacksonEventDeserializer;
import com.eventprojection.dispatcher.EventDispatcher;
import com.eventprojection.handler.OrderProjectionHandler;
import com.eventprojection.handler.ProjectionHandler;
import com.eventprojection.handler.UserStatsHandler;
import com.eventprojection.metrics.AppMetrics;
import com.eventprojection.offset.PostgresOffsetStore;
import com.eventprojection.resilience.CircuitBreakerFactory;
import com.eventprojection.resilience.RetryPolicy;
import com.eventprojection.transaction.TransactionManager;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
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

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * ЛР 7: интеграционные тесты режимов деградации.
 * <p>
 * Используется {@link DegradationController#forceMode} — мы не симулируем
 * реальный lag, а явно ставим нужный режим и проверяем поведение dispatcher'а.
 */
@Testcontainers
@Tag("integration")
class DegradationTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("test")
            .withUsername("test")
            .withPassword("test");

    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.0"));

    private HikariDataSource dataSource;
    private AppMetrics metrics;
    private DegradationController degradationController;
    private ConsumerLoop consumerLoop;
    private Thread consumerThread;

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
        // высокие пороги — естественной деградации в этих тестах не будет, используем forceMode
        degradationController = new DegradationController(
                metrics::consumerLag, dataSource,
                Long.MAX_VALUE / 4, Long.MAX_VALUE / 2, Long.MAX_VALUE, 5);
        metrics.bindDegradationController(degradationController);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (consumerLoop != null) consumerLoop.shutdown();
        if (consumerThread != null) consumerThread.join(10_000);
        if (dataSource != null) dataSource.close();
    }

    @Test
    void priorityDropShouldSkipItemAddedAndKeepStatuses() throws Exception {
        String topic = "priority-drop-topic-" + System.nanoTime();
        createTopic(topic, 1);

        degradationController.forceMode(DegradationMode.PRIORITY_DROP);
        startConsumer(topic, "prio-drop-test-" + System.nanoTime());

        try (KafkaProducer<String, String> producer = createProducer()) {
            String orderId = "PD-1";
            producer.send(new ProducerRecord<>(topic, orderId,
                    "{\"type\":\"OrderCreated\",\"orderId\":\"PD-1\",\"userId\":\"U-PD\"," +
                            "\"timestamp\":\"2024-01-01T10:00:00Z\"}")).get();
            producer.send(new ProducerRecord<>(topic, orderId,
                    "{\"type\":\"ItemAdded\",\"orderId\":\"PD-1\",\"itemName\":\"X\"," +
                            "\"price\":\"100.00\",\"quantity\":1,\"timestamp\":\"2024-01-01T10:01:00Z\"}")).get();
            producer.send(new ProducerRecord<>(topic, orderId,
                    "{\"type\":\"ItemAdded\",\"orderId\":\"PD-1\",\"itemName\":\"Y\"," +
                            "\"price\":\"50.00\",\"quantity\":2,\"timestamp\":\"2024-01-01T10:02:00Z\"}")).get();
            producer.send(new ProducerRecord<>(topic, orderId,
                    "{\"type\":\"StatusChanged\",\"orderId\":\"PD-1\",\"newStatus\":\"delivered\"," +
                            "\"timestamp\":\"2024-01-01T10:03:00Z\"}")).get();
            producer.flush();
        }

        assertWithRetry(() -> {
            try (Connection conn = dataSource.getConnection();
                 Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery(
                         "SELECT items_count, total_price, status FROM orders_projection WHERE order_id = 'PD-1'")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getInt("items_count")).isZero();
                assertThat(rs.getBigDecimal("total_price")).isEqualByComparingTo("0.00");
                assertThat(rs.getString("status")).isEqualTo("delivered");
            }
        }, 30, 500);

        // Оба ItemAdded должны быть отброшены, остальные обработаны
        assertThat(metrics.eventsDropped().count()).isEqualTo(2);
        assertThat(metrics.eventsProcessed().count()).isEqualTo(2);
    }

    @Test
    void samplingShouldProcessEveryNthEvent() throws Exception {
        String topic = "sampling-topic-" + System.nanoTime();
        createTopic(topic, 1);

        // factor=5: events 5 и 10 обработаны, 8 дропнуты
        degradationController.forceMode(DegradationMode.SAMPLING);
        startConsumer(topic, "sampling-test-" + System.nanoTime());

        try (KafkaProducer<String, String> producer = createProducer()) {
            for (int i = 1; i <= 10; i++) {
                producer.send(new ProducerRecord<>(topic, "key",
                        "{\"type\":\"OrderCreated\",\"orderId\":\"S-" + i + "\"," +
                                "\"userId\":\"U-S\"," +
                                "\"timestamp\":\"2024-01-01T10:" + String.format("%02d", i) + ":00Z\"}")).get();
            }
            producer.flush();
        }

        assertWithRetry(() -> assertThat(metrics.eventsDropped().count()).isEqualTo(8), 30, 500);
        assertWithRetry(() -> assertThat(metrics.eventsProcessed().count()).isEqualTo(2), 30, 500);

        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM orders_projection")) {
            rs.next();
            assertThat(rs.getInt(1)).isEqualTo(2);
        }
    }

    @Test
    void shouldRecoverToNormalAfterModeReset() throws Exception {
        String topic = "recovery-topic-" + System.nanoTime();
        createTopic(topic, 1);

        degradationController.forceMode(DegradationMode.PRIORITY_DROP);
        startConsumer(topic, "recovery-test-" + System.nanoTime());

        try (KafkaProducer<String, String> producer = createProducer()) {
            // ItemAdded в режиме PRIORITY_DROP — должен быть дропнут
            producer.send(new ProducerRecord<>(topic, "k",
                    "{\"type\":\"OrderCreated\",\"orderId\":\"R-1\",\"userId\":\"U-R\"," +
                            "\"timestamp\":\"2024-01-01T10:00:00Z\"}")).get();
            producer.send(new ProducerRecord<>(topic, "k",
                    "{\"type\":\"ItemAdded\",\"orderId\":\"R-1\",\"itemName\":\"X\"," +
                            "\"price\":\"50.00\",\"quantity\":1,\"timestamp\":\"2024-01-01T10:01:00Z\"}")).get();
            producer.flush();

            assertWithRetry(() -> assertThat(metrics.eventsDropped().count()).isEqualTo(1), 30, 500);

            // Возвращаемся в NORMAL — следующий ItemAdded должен быть применён
            degradationController.forceMode(DegradationMode.NORMAL);
            producer.send(new ProducerRecord<>(topic, "k",
                    "{\"type\":\"ItemAdded\",\"orderId\":\"R-1\",\"itemName\":\"Y\"," +
                            "\"price\":\"75.00\",\"quantity\":2,\"timestamp\":\"2024-01-01T10:02:00Z\"}")).get();
            producer.flush();
        }

        assertWithRetry(() -> {
            try (Connection conn = dataSource.getConnection();
                 Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery(
                         "SELECT items_count, total_price FROM orders_projection WHERE order_id = 'R-1'")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getInt("items_count")).isEqualTo(2);
                assertThat(rs.getBigDecimal("total_price")).isEqualByComparingTo("150.00");
            }
        }, 30, 500);
    }

    @Test
    void batchModeShouldWriteRecordsInSingleTransaction() throws Exception {
        String topic = "batch-topic-" + System.nanoTime();
        createTopic(topic, 1);

        degradationController.forceMode(DegradationMode.BATCH);
        startConsumer(topic, "batch-test-" + System.nanoTime());

        int total = 20;
        try (KafkaProducer<String, String> producer = createProducer()) {
            for (int i = 1; i <= total; i++) {
                producer.send(new ProducerRecord<>(topic, "k",
                        "{\"type\":\"OrderCreated\",\"orderId\":\"B-" + i + "\"," +
                                "\"userId\":\"U-B\"," +
                                "\"timestamp\":\"2024-01-01T10:" + String.format("%02d", i % 60) + ":00Z\"}"));
            }
            producer.flush();
        }

        assertWithRetry(() -> {
            try (Connection conn = dataSource.getConnection();
                 Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM orders_projection")) {
                rs.next();
                assertThat(rs.getInt(1)).isEqualTo(total);
            }
        }, 60, 500);

        // В BATCH-режиме offset тоже пишется в batch'е, поэтому записей в consumer_offsets
        // меньше, чем total (несколько событий — один commit).
        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(
                     "SELECT \"offset\" FROM consumer_offsets WHERE topic = '" + topic + "' AND partition = 0")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getLong("offset")).isEqualTo(total);
        }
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
                CircuitBreakerFactory.disabled("degradation-test"),
                metrics,
                degradationController
        );
        KafkaConsumer<String, String> consumer = createConsumer(groupId);
        consumerLoop = new ConsumerLoop(consumer, dispatcher, offsetStore, topic);
        consumerThread = new Thread(consumerLoop, "degradation-consumer");
        consumerThread.start();
    }

    private void createTopic(String topic, int partitions) throws Exception {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        try (AdminClient admin = AdminClient.create(props)) {
            admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1))).all().get();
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

    @FunctionalInterface
    interface ThrowingRunnable {
        void run() throws Exception;
    }
}
