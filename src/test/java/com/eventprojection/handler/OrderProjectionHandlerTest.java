package com.eventprojection.handler;

import com.eventprojection.event.*;
import org.junit.jupiter.api.*;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.io.InputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
@Tag("integration")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class OrderProjectionHandlerTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("test")
            .withUsername("test")
            .withPassword("test");

    private static Connection connection;
    private final OrderProjectionHandler handler = new OrderProjectionHandler();

    @BeforeAll
    static void initSchema() throws Exception {
        connection = DriverManager.getConnection(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
        String sql = new String(
                OrderProjectionHandlerTest.class.getResourceAsStream("/db/init.sql").readAllBytes(),
                StandardCharsets.UTF_8);
        connection.createStatement().execute(sql);
    }

    @AfterAll
    static void close() throws Exception {
        if (connection != null) connection.close();
    }

    @Test
    @Order(1)
    void shouldInsertOrderOnCreated() throws Exception {
        var event = new OrderCreated("ORD-100", "USER-1", Instant.parse("2024-01-01T10:00:00Z"));

        handler.handle(event, connection);

        ResultSet rs = connection.createStatement().executeQuery(
                "SELECT * FROM orders_projection WHERE order_id = 'ORD-100'");
        assertThat(rs.next()).isTrue();
        assertThat(rs.getString("user_id")).isEqualTo("USER-1");
        assertThat(rs.getInt("items_count")).isEqualTo(0);
        assertThat(rs.getBigDecimal("total_price").compareTo(BigDecimal.ZERO)).isEqualTo(0);
        assertThat(rs.getString("status")).isEqualTo("created");
    }

    @Test
    @Order(2)
    void shouldUpdateOnItemAdded() throws Exception {
        var event = new ItemAdded("ORD-100", "Laptop", new BigDecimal("999.99"), 2, Instant.parse("2024-01-01T10:01:00Z"));

        handler.handle(event, connection);

        ResultSet rs = connection.createStatement().executeQuery(
                "SELECT * FROM orders_projection WHERE order_id = 'ORD-100'");
        assertThat(rs.next()).isTrue();
        assertThat(rs.getInt("items_count")).isEqualTo(2);
        assertThat(rs.getBigDecimal("total_price")).isEqualByComparingTo(new BigDecimal("1999.98"));
    }

    @Test
    @Order(3)
    void shouldUpdateStatusOnStatusChanged() throws Exception {
        var event = new StatusChanged("ORD-100", "paid", Instant.parse("2024-01-01T11:00:00Z"));

        handler.handle(event, connection);

        ResultSet rs = connection.createStatement().executeQuery(
                "SELECT status FROM orders_projection WHERE order_id = 'ORD-100'");
        assertThat(rs.next()).isTrue();
        assertThat(rs.getString("status")).isEqualTo("paid");
    }

    @Test
    @Order(4)
    void shouldSetCancelledStatus() throws Exception {
        var event = new OrderCancelled("ORD-100", "Changed mind", Instant.parse("2024-01-01T12:00:00Z"));

        handler.handle(event, connection);

        ResultSet rs = connection.createStatement().executeQuery(
                "SELECT status FROM orders_projection WHERE order_id = 'ORD-100'");
        assertThat(rs.next()).isTrue();
        assertThat(rs.getString("status")).isEqualTo("cancelled");
    }

    @Test
    @Order(5)
    void shouldAccumulateMultipleItems() throws Exception {
        // Create fresh order
        handler.handle(new OrderCreated("ORD-200", "USER-2", Instant.parse("2024-02-01T10:00:00Z")), connection);
        handler.handle(new ItemAdded("ORD-200", "Mouse", new BigDecimal("25.00"), 1, Instant.parse("2024-02-01T10:01:00Z")), connection);
        handler.handle(new ItemAdded("ORD-200", "Keyboard", new BigDecimal("75.00"), 1, Instant.parse("2024-02-01T10:02:00Z")), connection);

        ResultSet rs = connection.createStatement().executeQuery(
                "SELECT * FROM orders_projection WHERE order_id = 'ORD-200'");
        assertThat(rs.next()).isTrue();
        assertThat(rs.getInt("items_count")).isEqualTo(2);
        assertThat(rs.getBigDecimal("total_price")).isEqualByComparingTo(new BigDecimal("100.00"));
    }

    @Test
    @Order(6)
    void shouldIgnoreDuplicateItemAddedWithSameTimestamp() throws Exception {
        handler.handle(new OrderCreated("ORD-300", "USER-3", Instant.parse("2024-03-01T10:00:00Z")), connection);

        var itemAdded = new ItemAdded("ORD-300", "Laptop", new BigDecimal("500.00"), 1, Instant.parse("2024-03-01T10:01:00Z"));
        assertThat(handler.handle(itemAdded, connection)).isEqualTo(HandleResult.APPLIED);
        assertThat(handler.handle(itemAdded, connection)).isEqualTo(HandleResult.IGNORED);

        ResultSet rs = connection.createStatement().executeQuery(
                "SELECT items_count, total_price FROM orders_projection WHERE order_id = 'ORD-300'");
        assertThat(rs.next()).isTrue();
        assertThat(rs.getInt("items_count")).isEqualTo(1);
        assertThat(rs.getBigDecimal("total_price")).isEqualByComparingTo(new BigDecimal("500.00"));
    }

    @Test
    @Order(7)
    void shouldIgnoreOlderStatusChangedEvent() throws Exception {
        handler.handle(new OrderCreated("ORD-400", "USER-4", Instant.parse("2024-04-01T10:00:00Z")), connection);

        assertThat(handler.handle(new StatusChanged("ORD-400", "shipped", Instant.parse("2024-04-01T12:00:00Z")), connection))
                .isEqualTo(HandleResult.APPLIED);
        assertThat(handler.handle(new StatusChanged("ORD-400", "paid", Instant.parse("2024-04-01T11:00:00Z")), connection))
                .isEqualTo(HandleResult.IGNORED);

        ResultSet rs = connection.createStatement().executeQuery(
                "SELECT status FROM orders_projection WHERE order_id = 'ORD-400'");
        assertThat(rs.next()).isTrue();
        assertThat(rs.getString("status")).isEqualTo("shipped");
    }
}
