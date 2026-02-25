package com.eventprojection.handler;

import com.eventprojection.event.*;
import org.junit.jupiter.api.*;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
@Tag("integration")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class UserStatsHandlerTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("test")
            .withUsername("test")
            .withPassword("test");

    private static Connection connection;
    private final OrderProjectionHandler orderHandler = new OrderProjectionHandler();
    private final UserStatsHandler statsHandler = new UserStatsHandler();

    @BeforeAll
    static void initSchema() throws Exception {
        connection = DriverManager.getConnection(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
        String sql = new String(
                UserStatsHandlerTest.class.getResourceAsStream("/db/init.sql").readAllBytes(),
                StandardCharsets.UTF_8);
        connection.createStatement().execute(sql);
    }

    @AfterAll
    static void close() throws Exception {
        if (connection != null) connection.close();
    }

    @Test
    @Order(1)
    void shouldCreateUserStatsOnOrderCreated() throws Exception {
        var event = new OrderCreated("ORD-S1", "USER-S1", Instant.parse("2024-01-01T10:00:00Z"));

        orderHandler.handle(event, connection);
        statsHandler.handle(event, connection);

        ResultSet rs = connection.createStatement().executeQuery(
                "SELECT * FROM user_stats WHERE user_id = 'USER-S1'");
        assertThat(rs.next()).isTrue();
        assertThat(rs.getInt("total_orders")).isEqualTo(1);
        assertThat(rs.getBigDecimal("total_spent").compareTo(BigDecimal.ZERO)).isEqualTo(0);
        assertThat(rs.getInt("cancelled")).isEqualTo(0);
    }

    @Test
    @Order(2)
    void shouldIncrementOrdersOnSecondOrder() throws Exception {
        var event = new OrderCreated("ORD-S2", "USER-S1", Instant.parse("2024-01-02T10:00:00Z"));

        orderHandler.handle(event, connection);
        statsHandler.handle(event, connection);

        ResultSet rs = connection.createStatement().executeQuery(
                "SELECT total_orders FROM user_stats WHERE user_id = 'USER-S1'");
        assertThat(rs.next()).isTrue();
        assertThat(rs.getInt("total_orders")).isEqualTo(2);
    }

    @Test
    @Order(3)
    void shouldIncrementCancelledOnOrderCancelled() throws Exception {
        var event = new OrderCancelled("ORD-S2", "No reason", Instant.parse("2024-01-03T10:00:00Z"));

        orderHandler.handle(event, connection);
        statsHandler.handle(event, connection);

        ResultSet rs = connection.createStatement().executeQuery(
                "SELECT cancelled FROM user_stats WHERE user_id = 'USER-S1'");
        assertThat(rs.next()).isTrue();
        assertThat(rs.getInt("cancelled")).isEqualTo(1);
    }

    @Test
    @Order(4)
    void shouldAddTotalSpentOnDelivery() throws Exception {
        // Add items to ORD-S1 then deliver
        orderHandler.handle(new ItemAdded("ORD-S1", "Item1", new BigDecimal("100.00"), 1, Instant.parse("2024-01-01T11:00:00Z")), connection);
        orderHandler.handle(new ItemAdded("ORD-S1", "Item2", new BigDecimal("50.00"), 2, Instant.parse("2024-01-01T11:01:00Z")), connection);

        var delivered = new StatusChanged("ORD-S1", "delivered", Instant.parse("2024-01-04T10:00:00Z"));
        orderHandler.handle(delivered, connection);
        statsHandler.handle(delivered, connection);

        ResultSet rs = connection.createStatement().executeQuery(
                "SELECT total_spent FROM user_stats WHERE user_id = 'USER-S1'");
        assertThat(rs.next()).isTrue();
        assertThat(rs.getBigDecimal("total_spent")).isEqualByComparingTo(new BigDecimal("200.00"));
    }

    @Test
    @Order(5)
    void shouldNotUpdateStatsOnPaidStatus() throws Exception {
        var event = new StatusChanged("ORD-S1", "paid", Instant.parse("2024-01-05T10:00:00Z"));

        assertThat(statsHandler.supports(event)).isFalse();
    }

    @Test
    @Order(6)
    void shouldNotUpdateStatsOnItemAdded() throws Exception {
        var event = new ItemAdded("ORD-S1", "Item3", new BigDecimal("30.00"), 1, Instant.parse("2024-01-06T10:00:00Z"));

        assertThat(statsHandler.supports(event)).isFalse();
    }
}
