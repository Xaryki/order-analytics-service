package com.eventprojection.integration;

import com.eventprojection.consumer.ConsumerLoop;
import com.eventprojection.deserializer.JacksonEventDeserializer;
import com.eventprojection.dispatcher.EventDispatcher;
import com.eventprojection.handler.OrderProjectionHandler;
import com.eventprojection.handler.ProjectionHandler;
import com.eventprojection.handler.UserStatsHandler;
import com.eventprojection.offset.OffsetStore;
import com.eventprojection.offset.PostgresOffsetStore;
import com.eventprojection.transaction.TransactionManager;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.*;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.List;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Интеграционные тесты exactly-once семантики (ЛР 3):
 * <p>
 * 1. Рестарт после обработки → продолжает с последнего offset'а, без дублей
 * 2. Одно событие отправлено дважды → в витрине одна корректная строка (идемпотентность)
 * 3. Offset и данные сохраняются атомарно в одной транзакции
 * <p>
 * Каждый тест использует уникальный Kafka-топик, чтобы не было «загрязнения»
 * событиями от других тестов (Kafka-топики не очищаются между тестами).
 */
@Testcontainers
@Tag("integration")
class ExactlyOnceTest {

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
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(postgres.getJdbcUrl());
        config.setUsername(postgres.getUsername());
        config.setPassword(postgres.getPassword());
        config.setMaximumPoolSize(5);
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
    }

    @AfterEach
    void tearDown() {
        if (dataSource != null) dataSource.close();
    }

    /**
     * Тест: рестарт сервиса → продолжает с последнего offset'а, без потерь и дублей.
     */
    @Test
    void shouldContinueFromLastOffsetAfterRestart() throws Exception {
        String topic = "restart-topic-" + System.nanoTime();
        String groupId = "restart-test-" + System.nanoTime();

        // Отправляем первые 5 событий
        try (KafkaProducer<String, String> producer = createProducer()) {
            for (int i = 1; i <= 5; i++) {
                String event = String.format(
                        """
                        {"type":"OrderCreated","orderId":"R-ORD-%d","userId":"U1","timestamp":"2024-01-01T10:0%d:00Z"}""", i, i);
                producer.send(new ProducerRecord<>(topic, event.trim())).get();
            }
            producer.flush();
        }

        // Consumer #1: обрабатывает первые 5
        PostgresOffsetStore offsetStore = new PostgresOffsetStore(dataSource);
        ConsumerLoop loop1 = startConsumerLoop(groupId, offsetStore, topic);
        Thread thread1 = new Thread(loop1, "consumer-1");
        thread1.start();

        // Ждём обработки
        assertWithRetry(() -> {
            try (Connection conn = dataSource.getConnection()) {
                ResultSet rs = conn.createStatement().executeQuery("SELECT COUNT(*) FROM orders_projection");
                rs.next();
                assertThat(rs.getInt(1)).isEqualTo(5);
            }
        }, 30, 1000);

        // Останавливаем consumer #1
        loop1.shutdown();
        thread1.join(10_000);

        // Проверяем, что offset сохранён в БД
        long storedOffset = offsetStore.getOffset(topic, 0);
        assertThat(storedOffset).isGreaterThan(0);

        // Отправляем ещё 5 событий
        try (KafkaProducer<String, String> producer = createProducer()) {
            for (int i = 6; i <= 10; i++) {
                String event = String.format(
                        """
                        {"type":"OrderCreated","orderId":"R-ORD-%d","userId":"U1","timestamp":"2024-01-02T10:0%d:00Z"}""", i, i - 5);
                producer.send(new ProducerRecord<>(topic, event.trim())).get();
            }
            producer.flush();
        }

        // Consumer #2: должен продолжить с сохранённого offset'а
        ConsumerLoop loop2 = startConsumerLoop(groupId, offsetStore, topic);
        Thread thread2 = new Thread(loop2, "consumer-2");
        thread2.start();

        // Ждём обработки всех 10
        assertWithRetry(() -> {
            try (Connection conn = dataSource.getConnection()) {
                ResultSet rs = conn.createStatement().executeQuery("SELECT COUNT(*) FROM orders_projection");
                rs.next();
                assertThat(rs.getInt(1)).isEqualTo(10);
            }
        }, 30, 1000);

        loop2.shutdown();
        thread2.join(5000);

        // Итоговая проверка: ровно 10 заказов, без дублей
        try (Connection conn = dataSource.getConnection()) {
            ResultSet rs = conn.createStatement().executeQuery("SELECT COUNT(*) FROM orders_projection");
            rs.next();
            assertThat(rs.getInt(1)).isEqualTo(10);

            ResultSet rs2 = conn.createStatement().executeQuery(
                    "SELECT COUNT(DISTINCT order_id) FROM orders_projection");
            rs2.next();
            assertThat(rs2.getInt(1)).isEqualTo(10);
        }
    }

    /**
     * Тест: одно и то же OrderCreated отправлено дважды →
     * благодаря идемпотентному UPSERT в витрине остаётся одна строка.
     */
    @Test
    void shouldHandleDuplicateEventIdempotently() throws Exception {
        String topic = "dup-topic-" + System.nanoTime();
        String groupId = "idempotent-test-" + System.nanoTime();

        String duplicateEvent = """
                {"type":"OrderCreated","orderId":"DUP-1","userId":"U1","timestamp":"2024-01-01T10:00:00Z"}""";

        // Отправляем одно и то же событие дважды
        try (KafkaProducer<String, String> producer = createProducer()) {
            producer.send(new ProducerRecord<>(topic, duplicateEvent.trim())).get();
            producer.send(new ProducerRecord<>(topic, duplicateEvent.trim())).get();
            producer.flush();
        }

        PostgresOffsetStore offsetStore = new PostgresOffsetStore(dataSource);
        ConsumerLoop loop = startConsumerLoop(groupId, offsetStore, topic);
        Thread thread = new Thread(loop, "consumer-dup");
        thread.start();

        // Ждём обработки обоих записей из Kafka
        Thread.sleep(5000);

        loop.shutdown();
        thread.join(5000);

        // Проверяем: в витрине ровно одна строка (ON CONFLICT DO UPDATE)
        try (Connection conn = dataSource.getConnection()) {
            ResultSet rs = conn.createStatement().executeQuery(
                    "SELECT COUNT(*) FROM orders_projection WHERE order_id = 'DUP-1'");
            rs.next();
            assertThat(rs.getInt(1)).isEqualTo(1);

            ResultSet rs2 = conn.createStatement().executeQuery(
                    "SELECT total_orders FROM user_stats WHERE user_id = 'U1'");
            rs2.next();
            assertThat(rs2.getInt("total_orders")).isEqualTo(1);
        }
    }

    @Test
    void shouldRollbackProjectionIfOffsetSaveFailsBeforeCommit() throws Exception {
        String topic = "rollback-topic-" + System.nanoTime();
        String groupId = "rollback-test-" + System.nanoTime();

        try (KafkaProducer<String, String> producer = createProducer()) {
            producer.send(new ProducerRecord<>(topic, """
                    {"type":"OrderCreated","orderId":"ROLLBACK-1","userId":"U1","timestamp":"2024-01-01T10:00:00Z"}""".trim())).get();
            producer.flush();
        }

        PostgresOffsetStore baseOffsetStore = new PostgresOffsetStore(dataSource);
        ConsumerLoop failingLoop = startConsumerLoop(groupId, new AlwaysFailingOffsetStore(baseOffsetStore), topic);
        Thread failingThread = new Thread(failingLoop, "consumer-failing-offset");
        failingThread.start();

        // Дадим loop'у попытаться обработать запись и откатить транзакцию.
        // С always-failing offset store loop бесконечно ретраит — останавливаем явно.
        Thread.sleep(2000);
        failingLoop.shutdown();
        failingThread.join(10_000);

        try (Connection conn = dataSource.getConnection()) {
            ResultSet rs1 = conn.createStatement().executeQuery(
                    "SELECT COUNT(*) FROM orders_projection WHERE order_id = 'ROLLBACK-1'");
            rs1.next();
            assertThat(rs1.getInt(1)).isEqualTo(0);

            ResultSet rs2 = conn.createStatement().executeQuery(
                    "SELECT COUNT(*) FROM consumer_offsets WHERE topic = '" + topic + "'");
            rs2.next();
            assertThat(rs2.getInt(1)).isEqualTo(0);
        }

        ConsumerLoop retryLoop = startConsumerLoop(groupId, baseOffsetStore, topic);
        Thread retryThread = new Thread(retryLoop, "consumer-retry");
        retryThread.start();

        assertWithRetry(() -> {
            try (Connection conn = dataSource.getConnection()) {
                ResultSet rs = conn.createStatement().executeQuery(
                        "SELECT COUNT(*) FROM orders_projection WHERE order_id = 'ROLLBACK-1'");
                rs.next();
                assertThat(rs.getInt(1)).isEqualTo(1);
            }
        }, 20, 500);

        retryLoop.shutdown();
        retryThread.join(5000);
    }

    /**
     * Тест: полный цикл жизни заказа с exactly-once —
     * проекция и offset'ы обновляются атомарно.
     */
    @Test
    void shouldProcessFullLifecycleWithExactlyOnce() throws Exception {
        String topic = "lifecycle-topic-" + System.nanoTime();
        String groupId = "lifecycle-test-" + System.nanoTime();

        try (KafkaProducer<String, String> producer = createProducer()) {
            List<String> events = List.of(
                    """
                    {"type":"OrderCreated","orderId":"EO-1","userId":"U1","timestamp":"2024-01-01T10:00:00Z"}""",
                    """
                    {"type":"ItemAdded","orderId":"EO-1","itemName":"Laptop","price":"1000.00","quantity":1,"timestamp":"2024-01-01T10:01:00Z"}""",
                    """
                    {"type":"StatusChanged","orderId":"EO-1","newStatus":"paid","timestamp":"2024-01-01T11:00:00Z"}""",
                    """
                    {"type":"StatusChanged","orderId":"EO-1","newStatus":"shipped","timestamp":"2024-01-01T12:00:00Z"}""",
                    """
                    {"type":"StatusChanged","orderId":"EO-1","newStatus":"delivered","timestamp":"2024-01-01T13:00:00Z"}"""
            );

            for (String event : events) {
                producer.send(new ProducerRecord<>(topic, event.trim())).get();
            }
            producer.flush();
        }

        PostgresOffsetStore offsetStore = new PostgresOffsetStore(dataSource);
        ConsumerLoop loop = startConsumerLoop(groupId, offsetStore, topic);
        Thread thread = new Thread(loop, "consumer-lifecycle");
        thread.start();

        assertWithRetry(() -> {
            try (Connection conn = dataSource.getConnection()) {
                // Проверяем проекцию заказа
                ResultSet rs1 = conn.createStatement().executeQuery(
                        "SELECT * FROM orders_projection WHERE order_id = 'EO-1'");
                assertThat(rs1.next()).isTrue();
                assertThat(rs1.getString("status")).isEqualTo("delivered");
                assertThat(rs1.getInt("items_count")).isEqualTo(1);
                assertThat(rs1.getBigDecimal("total_price")).isEqualByComparingTo("1000.00");

                // Проверяем статистику пользователя
                ResultSet rs2 = conn.createStatement().executeQuery(
                        "SELECT * FROM user_stats WHERE user_id = 'U1'");
                assertThat(rs2.next()).isTrue();
                assertThat(rs2.getInt("total_orders")).isEqualTo(1);
                assertThat(rs2.getBigDecimal("total_spent")).isEqualByComparingTo("1000.00");

                // Проверяем, что offset сохранён
                ResultSet rs3 = conn.createStatement().executeQuery(
                        "SELECT COUNT(*) FROM consumer_offsets WHERE topic = '" + topic + "'");
                rs3.next();
                assertThat(rs3.getInt(1)).isGreaterThan(0);
            }
        }, 15, 500);

        loop.shutdown();
        thread.join(5000);
    }

    private ConsumerLoop startConsumerLoop(String groupId, OffsetStore offsetStore, String topic) {
        List<ProjectionHandler> handlers = List.of(
                new OrderProjectionHandler(),
                new UserStatsHandler()
        );
        TransactionManager txManager = new TransactionManager(dataSource);
        EventDispatcher dispatcher = new EventDispatcher(
                new JacksonEventDeserializer(),
                handlers,
                txManager,
                offsetStore
        );

        KafkaConsumer<String, String> consumer = createConsumer(groupId);
        return new ConsumerLoop(consumer, dispatcher, offsetStore, topic);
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
        Exception lastError = null;
        for (int i = 0; i < maxAttempts; i++) {
            try {
                assertion.run();
                return;
            } catch (Exception | AssertionError e) {
                lastError = (e instanceof Exception ex) ? ex : new RuntimeException(e);
                Thread.sleep(delayMs);
            }
        }
        throw new AssertionError("Assertion failed after " + maxAttempts + " attempts", lastError);
    }

    @FunctionalInterface
    interface ThrowingRunnable {
        void run() throws Exception;
    }

    /**
     * Offset store, который всегда падает при сохранении offset'а.
     * Использован для проверки атомарности: transaction откатится, и ни
     * projection, ни offset не должны попасть в БД.
     */
    static class AlwaysFailingOffsetStore implements OffsetStore {
        private final OffsetStore delegate;

        AlwaysFailingOffsetStore(OffsetStore delegate) {
            this.delegate = delegate;
        }

        @Override
        public long getOffset(String topic, int partition) {
            return delegate.getOffset(topic, partition);
        }

        @Override
        public void saveOffset(String topic, int partition, long offset, Connection connection) throws java.sql.SQLException {
            throw new java.sql.SQLException("Simulated DB error before commit");
        }
    }
}
