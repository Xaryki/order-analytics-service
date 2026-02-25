package com.eventprojection.db;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.*;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
@Tag("integration")
class DatabaseSchemaTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("projections_test")
            .withUsername("test")
            .withPassword("test");

    @Test
    void shouldCreateAllTablesSuccessfully() throws Exception {
        String sql = loadSql("/db/init.sql");

        try (Connection conn = DriverManager.getConnection(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
             Statement stmt = conn.createStatement()) {

            stmt.execute(sql);

            // Verify orders_projection table
            ResultSet rs = conn.getMetaData().getColumns(null, null, "orders_projection", null);
            assertThat(collectColumnNames(rs)).containsExactlyInAnyOrder(
                    "order_id", "user_id", "items_count", "total_price",
                    "status", "created_at", "updated_at"
            );

            // Verify user_stats table
            rs = conn.getMetaData().getColumns(null, null, "user_stats", null);
            assertThat(collectColumnNames(rs)).containsExactlyInAnyOrder(
                    "user_id", "total_orders", "total_spent", "cancelled", "last_order_at"
            );

            // Verify consumer_offsets table
            rs = conn.getMetaData().getColumns(null, null, "consumer_offsets", null);
            assertThat(collectColumnNames(rs)).containsExactlyInAnyOrder(
                    "topic", "partition", "offset_val"
            );
        }
    }

    @Test
    void shouldBeIdempotent() throws Exception {
        String sql = loadSql("/db/init.sql");

        try (Connection conn = DriverManager.getConnection(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
             Statement stmt = conn.createStatement()) {

            // Execute twice — should not fail
            stmt.execute(sql);
            stmt.execute(sql);

            ResultSet rs = stmt.executeQuery(
                    "SELECT COUNT(*) FROM information_schema.tables WHERE table_name IN ('orders_projection', 'user_stats', 'consumer_offsets')");
            rs.next();
            assertThat(rs.getInt(1)).isEqualTo(3);
        }
    }

    @Test
    void shouldInsertAndQueryOrdersProjection() throws Exception {
        String sql = loadSql("/db/init.sql");

        try (Connection conn = DriverManager.getConnection(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
             Statement stmt = conn.createStatement()) {

            stmt.execute(sql);

            stmt.execute("""
                    INSERT INTO orders_projection (order_id, user_id, items_count, total_price, status, created_at, updated_at)
                    VALUES ('ORD-001', 'USER-1', 2, 150.00, 'created', NOW(), NOW())
                    """);

            ResultSet rs = stmt.executeQuery("SELECT * FROM orders_projection WHERE order_id = 'ORD-001'");
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString("user_id")).isEqualTo("USER-1");
            assertThat(rs.getInt("items_count")).isEqualTo(2);
            assertThat(rs.getBigDecimal("total_price").doubleValue()).isEqualTo(150.00);
        }
    }

    @Test
    void shouldInsertAndQueryUserStats() throws Exception {
        String sql = loadSql("/db/init.sql");

        try (Connection conn = DriverManager.getConnection(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
             Statement stmt = conn.createStatement()) {

            stmt.execute(sql);

            stmt.execute("""
                    INSERT INTO user_stats (user_id, total_orders, total_spent, cancelled, last_order_at)
                    VALUES ('USER-1', 5, 1250.00, 1, NOW())
                    """);

            ResultSet rs = stmt.executeQuery("SELECT * FROM user_stats WHERE user_id = 'USER-1'");
            assertThat(rs.next()).isTrue();
            assertThat(rs.getInt("total_orders")).isEqualTo(5);
            assertThat(rs.getInt("cancelled")).isEqualTo(1);
        }
    }

    @Test
    void shouldInsertAndQueryConsumerOffsets() throws Exception {
        String sql = loadSql("/db/init.sql");

        try (Connection conn = DriverManager.getConnection(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
             Statement stmt = conn.createStatement()) {

            stmt.execute(sql);

            stmt.execute("""
                    INSERT INTO consumer_offsets (topic, partition, offset_val)
                    VALUES ('domain-events', 0, 42)
                    ON CONFLICT (topic, partition) DO UPDATE SET offset_val = EXCLUDED.offset_val
                    """);

            ResultSet rs = stmt.executeQuery(
                    "SELECT offset_val FROM consumer_offsets WHERE topic = 'domain-events' AND partition = 0");
            assertThat(rs.next()).isTrue();
            assertThat(rs.getLong("offset_val")).isEqualTo(42);
        }
    }

    private java.util.List<String> collectColumnNames(ResultSet rs) throws SQLException {
        java.util.List<String> names = new java.util.ArrayList<>();
        while (rs.next()) {
            names.add(rs.getString("COLUMN_NAME"));
        }
        return names;
    }

    private String loadSql(String resourcePath) throws IOException {
        try (InputStream is = getClass().getResourceAsStream(resourcePath)) {
            if (is == null) {
                throw new RuntimeException("SQL resource not found: " + resourcePath);
            }
            return new String(is.readAllBytes(), StandardCharsets.UTF_8);
        }
    }
}
