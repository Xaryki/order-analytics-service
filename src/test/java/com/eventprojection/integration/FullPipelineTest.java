package com.eventprojection.integration;

import com.eventprojection.consumer.ConsumerLoop;
import com.eventprojection.deserializer.JacksonEventDeserializer;
import com.eventprojection.dispatcher.EventDispatcher;
import com.eventprojection.handler.OrderProjectionHandler;
import com.eventprojection.handler.ProjectionHandler;
import com.eventprojection.handler.UserStatsHandler;
import com.eventprojection.offset.PostgresOffsetStore;
import com.eventprojection.transaction.TransactionManager;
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

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.List;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
@Tag("integration")
class FullPipelineTest {

    private static final String TOPIC = "test-events";

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("test")
            .withUsername("test")
            .withPassword("test");

    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.0"));

    private HikariDataSource dataSource;
    private ConsumerLoop consumerLoop;
    private Thread consumerThread;

    @BeforeEach
    void setUp() throws Exception {
        // Init DataSource
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(postgres.getJdbcUrl());
        config.setUsername(postgres.getUsername());
        config.setPassword(postgres.getPassword());
        config.setMaximumPoolSize(5);
        dataSource = new HikariDataSource(config);

        // Init schema
        String sql = new String(
                getClass().getResourceAsStream("/db/init.sql").readAllBytes(),
                StandardCharsets.UTF_8);
        try (Connection conn = dataSource.getConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute(sql);
        }

        // Clean tables
        try (Connection conn = dataSource.getConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("DELETE FROM orders_projection");
            stmt.execute("DELETE FROM user_stats");
            stmt.execute("DELETE FROM consumer_offsets");
        }

        // Setup consumer + dispatcher with exactly-once (ЛР 3)
        List<ProjectionHandler> handlers = List.of(new OrderProjectionHandler(), new UserStatsHandler());
        PostgresOffsetStore offsetStore = new PostgresOffsetStore(dataSource);
        TransactionManager txManager = new TransactionManager(dataSource);
        EventDispatcher dispatcher = new EventDispatcher(
                new JacksonEventDeserializer(), handlers, txManager, offsetStore);

        KafkaConsumer<String, String> consumer = createConsumer();
        consumerLoop = new ConsumerLoop(consumer, dispatcher, offsetStore, TOPIC);
        consumerThread = new Thread(consumerLoop, "test-consumer");
        consumerThread.start();
    }

    @AfterEach
    void tearDown() throws Exception {
        if (consumerLoop != null) consumerLoop.shutdown();
        if (consumerThread != null) consumerThread.join(5000);
        if (dataSource != null) dataSource.close();
    }

    @Test
    void shouldProcessFullOrderLifecycle() throws Exception {
        try (KafkaProducer<String, String> producer = createProducer()) {
            // 10 events: create 2 orders, add items, change statuses, cancel one
            List<String> events = List.of(
                    // Order 1
                    """
                    {"type":"OrderCreated","orderId":"ORD-1","userId":"U1","timestamp":"2024-01-01T10:00:00Z"}""",
                    """
                    {"type":"ItemAdded","orderId":"ORD-1","itemName":"Laptop","price":"1000.00","quantity":1,"timestamp":"2024-01-01T10:01:00Z"}""",
                    """
                    {"type":"ItemAdded","orderId":"ORD-1","itemName":"Mouse","price":"25.00","quantity":2,"timestamp":"2024-01-01T10:02:00Z"}""",
                    """
                    {"type":"StatusChanged","orderId":"ORD-1","newStatus":"paid","timestamp":"2024-01-01T11:00:00Z"}""",
                    """
                    {"type":"StatusChanged","orderId":"ORD-1","newStatus":"shipped","timestamp":"2024-01-01T12:00:00Z"}""",
                    """
                    {"type":"StatusChanged","orderId":"ORD-1","newStatus":"delivered","timestamp":"2024-01-01T13:00:00Z"}""",

                    // Order 2
                    """
                    {"type":"OrderCreated","orderId":"ORD-2","userId":"U1","timestamp":"2024-01-02T10:00:00Z"}""",
                    """
                    {"type":"ItemAdded","orderId":"ORD-2","itemName":"Keyboard","price":"150.00","quantity":1,"timestamp":"2024-01-02T10:01:00Z"}""",
                    """
                    {"type":"StatusChanged","orderId":"ORD-2","newStatus":"paid","timestamp":"2024-01-02T11:00:00Z"}""",
                    """
                    {"type":"OrderCancelled","orderId":"ORD-2","reason":"Found cheaper","timestamp":"2024-01-02T12:00:00Z"}"""
            );

            for (String event : events) {
                producer.send(new ProducerRecord<>(TOPIC, event.trim())).get();
            }
            producer.flush();
        }

        // Wait for consumer to process all events
        assertWithRetry(() -> {
            try (Connection conn = dataSource.getConnection()) {
                // Check order 1
                ResultSet rs1 = conn.createStatement().executeQuery(
                        "SELECT * FROM orders_projection WHERE order_id = 'ORD-1'");
                assertThat(rs1.next()).isTrue();
                assertThat(rs1.getString("user_id")).isEqualTo("U1");
                assertThat(rs1.getInt("items_count")).isEqualTo(3);
                assertThat(rs1.getBigDecimal("total_price")).isEqualByComparingTo("1050.00");
                assertThat(rs1.getString("status")).isEqualTo("delivered");

                // Check order 2
                ResultSet rs2 = conn.createStatement().executeQuery(
                        "SELECT * FROM orders_projection WHERE order_id = 'ORD-2'");
                assertThat(rs2.next()).isTrue();
                assertThat(rs2.getInt("items_count")).isEqualTo(1);
                assertThat(rs2.getBigDecimal("total_price")).isEqualByComparingTo("150.00");
                assertThat(rs2.getString("status")).isEqualTo("cancelled");

                // Check user stats
                ResultSet rs3 = conn.createStatement().executeQuery(
                        "SELECT * FROM user_stats WHERE user_id = 'U1'");
                assertThat(rs3.next()).isTrue();
                assertThat(rs3.getInt("total_orders")).isEqualTo(2);
                assertThat(rs3.getBigDecimal("total_spent")).isEqualByComparingTo("1050.00");
                assertThat(rs3.getInt("cancelled")).isEqualTo(1);

                // Check that offsets are stored (ЛР 3)
                ResultSet rs4 = conn.createStatement().executeQuery(
                        "SELECT COUNT(*) FROM consumer_offsets WHERE topic = '" + TOPIC + "'");
                rs4.next();
                assertThat(rs4.getInt(1)).isGreaterThan(0);
            }
        }, 15, 500);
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

    private KafkaConsumer<String, String> createConsumer() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "test-group-" + System.nanoTime());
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
}
