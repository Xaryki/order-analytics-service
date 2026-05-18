package com.eventprojection.integration;

import com.eventprojection.consumer.ConsumerLoop;
import com.eventprojection.deserializer.JacksonEventDeserializer;
import com.eventprojection.dispatcher.EventDispatcher;
import com.eventprojection.handler.OrderProjectionHandler;
import com.eventprojection.handler.ProjectionHandler;
import com.eventprojection.handler.UserStatsHandler;
import com.eventprojection.offset.PostgresOffsetStore;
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
import java.util.Map;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * ЛР 5: проверка параллельной обработки по партициям и идемпотентности
 * при конкурентном доступе.
 */
@Testcontainers
@Tag("integration")
class HighLoadTest {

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
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(postgres.getJdbcUrl());
        config.setUsername(postgres.getUsername());
        config.setPassword(postgres.getPassword());
        config.setMaximumPoolSize(20); // запас под virtual threads per partition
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
    void tearDown() throws Exception {
        if (consumerLoop != null) consumerLoop.shutdown();
        if (consumerThread != null) consumerThread.join(10_000);
        if (dataSource != null) dataSource.close();
    }

    @Test
    void shouldProcessHighVolumeAcrossMultiplePartitions() throws Exception {
        int partitions = 5;
        int ordersCount = 200;
        String topic = "high-load-topic-" + System.nanoTime();
        createTopic(topic, partitions);

        startConsumer(topic, "high-load-" + System.nanoTime());

        try (KafkaProducer<String, String> producer = createProducer()) {
            for (int i = 1; i <= ordersCount; i++) {
                String orderId = "HL-ORD-" + i;
                String userId = "U" + (i % 10); // 10 пользователей
                producer.send(new ProducerRecord<>(topic, orderId,
                        json("OrderCreated", Map.of(
                                "orderId", orderId,
                                "userId", userId,
                                "timestamp", "2024-01-01T10:00:00Z"
                        ))));
                producer.send(new ProducerRecord<>(topic, orderId,
                        json("ItemAdded", Map.of(
                                "orderId", orderId,
                                "itemName", "Item-" + i,
                                "price", "100.00",
                                "quantity", 1,
                                "timestamp", "2024-01-01T10:01:00Z"
                        ))));
                producer.send(new ProducerRecord<>(topic, orderId,
                        json("StatusChanged", Map.of(
                                "orderId", orderId,
                                "newStatus", "paid",
                                "timestamp", "2024-01-01T10:02:00Z"
                        ))));
                producer.send(new ProducerRecord<>(topic, orderId,
                        json("StatusChanged", Map.of(
                                "orderId", orderId,
                                "newStatus", "delivered",
                                "timestamp", "2024-01-01T10:03:00Z"
                        ))));
            }
            producer.flush();
        }

        // 200 заказов × 4 события = 800 событий. Ждём, пока витрина наполнится.
        assertWithRetry(() -> {
            assertThat(rowCount("orders_projection")).isEqualTo(ordersCount);
            assertThat(deliveredCount()).isEqualTo(ordersCount);
        }, 60, 1000);

        // Проверки витрины
        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement()) {
            try (ResultSet rs = stmt.executeQuery(
                    "SELECT COUNT(*) FROM orders_projection WHERE items_count = 1 AND total_price = 100.00")) {
                rs.next();
                assertThat(rs.getInt(1)).isEqualTo(ordersCount);
            }
            try (ResultSet rs = stmt.executeQuery(
                    "SELECT SUM(total_orders) FROM user_stats")) {
                rs.next();
                assertThat(rs.getInt(1)).isEqualTo(ordersCount);
            }
        }
    }

    @Test
    void shouldRemainConsistentForDuplicateDeliveryAcrossPartitions() throws Exception {
        // Дубль-доставка одного и того же события в разные партиции.
        // Партиции обрабатываются параллельно в разных virtual thread'ах,
        // идемпотентный UPSERT (ON CONFLICT с проверкой updated_at) обязан
        // дать ровно одну строку в проекции и одно увеличение в user_stats.
        int partitions = 4;
        String topic = "concurrent-topic-" + System.nanoTime();
        createTopic(topic, partitions);

        startConsumer(topic, "concurrent-" + System.nanoTime());

        try (KafkaProducer<String, String> producer = createProducer()) {
            String orderId = "CONC-1";
            String event = json("OrderCreated", Map.of(
                    "orderId", orderId, "userId", "U-CONC",
                    "timestamp", "2024-01-01T10:00:00Z"));
            // одно и то же событие — в две разные партиции
            producer.send(new ProducerRecord<>(topic, 0, null, event)).get();
            producer.send(new ProducerRecord<>(topic, 1, null, event)).get();
            producer.flush();
        }

        // Ждём, пока оба события точно пройдут через consumer.
        assertWithRetry(() -> {
            try (Connection conn = dataSource.getConnection();
                 Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery(
                         "SELECT COUNT(*) FROM consumer_offsets WHERE topic = '" + topic + "'")) {
                rs.next();
                assertThat(rs.getInt(1)).isGreaterThanOrEqualTo(2);
            }
        }, 30, 500);

        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement()) {
            try (ResultSet rs = stmt.executeQuery(
                    "SELECT COUNT(*) FROM orders_projection WHERE order_id = 'CONC-1'")) {
                rs.next();
                assertThat(rs.getInt(1)).isEqualTo(1);
            }
            try (ResultSet rs = stmt.executeQuery(
                    "SELECT total_orders FROM user_stats WHERE user_id = 'U-CONC'")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getInt("total_orders")).isEqualTo(1);
            }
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
                new JacksonEventDeserializer(), handlers, txManager, offsetStore);

        KafkaConsumer<String, String> consumer = createConsumer(groupId);
        consumerLoop = new ConsumerLoop(consumer, dispatcher, offsetStore, topic);
        consumerThread = new Thread(consumerLoop, "high-load-consumer");
        consumerThread.start();
    }

    private void createTopic(String topic, int partitions) throws Exception {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        try (AdminClient admin = AdminClient.create(props)) {
            admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1))).all().get();
        }
    }

    private int rowCount(String table) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM " + table)) {
            rs.next();
            return rs.getInt(1);
        }
    }

    private int deliveredCount() throws SQLException {
        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(
                     "SELECT COUNT(*) FROM orders_projection WHERE status = 'delivered'")) {
            rs.next();
            return rs.getInt(1);
        }
    }

    private static String json(String type, Map<String, ?> fields) {
        StringBuilder sb = new StringBuilder("{\"type\":\"").append(type).append("\"");
        for (var entry : fields.entrySet()) {
            sb.append(",\"").append(entry.getKey()).append("\":");
            Object v = entry.getValue();
            if (v instanceof Number) {
                sb.append(v);
            } else {
                sb.append("\"").append(v).append("\"");
            }
        }
        sb.append("}");
        return sb.toString();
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
