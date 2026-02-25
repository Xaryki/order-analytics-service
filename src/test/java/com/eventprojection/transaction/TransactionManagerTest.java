package com.eventprojection.transaction;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.*;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Интеграционные тесты TransactionManager:
 * - успешная транзакция фиксируется (COMMIT)
 * - при ошибке транзакция откатывается (ROLLBACK)
 * - данные консистентны после rollback'а
 */
@Testcontainers
@Tag("integration")
class TransactionManagerTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("test")
            .withUsername("test")
            .withPassword("test");

    private HikariDataSource dataSource;
    private TransactionManager txManager;

    @BeforeEach
    void setUp() throws Exception {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(postgres.getJdbcUrl());
        config.setUsername(postgres.getUsername());
        config.setPassword(postgres.getPassword());
        config.setMaximumPoolSize(3);
        dataSource = new HikariDataSource(config);

        String sql = new String(
                getClass().getResourceAsStream("/db/init.sql").readAllBytes(),
                StandardCharsets.UTF_8);
        try (Connection conn = dataSource.getConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute(sql);
            stmt.execute("DELETE FROM orders_projection");
            stmt.execute("DELETE FROM consumer_offsets");
        }

        txManager = new TransactionManager(dataSource);
    }

    @AfterEach
    void tearDown() {
        if (dataSource != null) dataSource.close();
    }

    @Test
    void shouldCommitOnSuccess() throws Exception {
        txManager.executeInTransaction(conn -> {
            conn.createStatement().execute("""
                    INSERT INTO orders_projection (order_id, user_id, items_count, total_price, status, created_at, updated_at)
                    VALUES ('TX-1', 'U1', 0, 0.00, 'created', NOW(), NOW())
                    """);
            conn.createStatement().execute("""
                    INSERT INTO consumer_offsets (topic, partition, offset_val) VALUES ('t', 0, 1)
                    ON CONFLICT (topic, partition) DO UPDATE SET offset_val = EXCLUDED.offset_val
                    """);
        });

        // Оба INSERT'а должны быть зафиксированы
        try (Connection conn = dataSource.getConnection(); Statement stmt = conn.createStatement()) {
            ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM orders_projection WHERE order_id = 'TX-1'");
            rs.next();
            assertThat(rs.getInt(1)).isEqualTo(1);

            rs = stmt.executeQuery("SELECT offset_val FROM consumer_offsets WHERE topic = 't' AND partition = 0");
            rs.next();
            assertThat(rs.getLong(1)).isEqualTo(1);
        }
    }

    @Test
    void shouldRollbackOnSQLException() {
        assertThatThrownBy(() -> txManager.executeInTransaction(conn -> {
            conn.createStatement().execute("""
                    INSERT INTO orders_projection (order_id, user_id, items_count, total_price, status, created_at, updated_at)
                    VALUES ('TX-2', 'U1', 0, 0.00, 'created', NOW(), NOW())
                    """);
            // Вызываем ошибку: дублирование PK
            conn.createStatement().execute("""
                    INSERT INTO orders_projection (order_id, user_id, items_count, total_price, status, created_at, updated_at)
                    VALUES ('TX-2', 'U1', 0, 0.00, 'created', NOW(), NOW())
                    """);
        })).isInstanceOf(SQLException.class);

        // Первый INSERT тоже должен откатиться
        try (Connection conn = dataSource.getConnection(); Statement stmt = conn.createStatement()) {
            ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM orders_projection WHERE order_id = 'TX-2'");
            rs.next();
            assertThat(rs.getInt(1)).isEqualTo(0);
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    @Test
    void shouldRollbackOnRuntimeException() {
        assertThatThrownBy(() -> txManager.executeInTransaction(conn -> {
            conn.createStatement().execute("""
                    INSERT INTO orders_projection (order_id, user_id, items_count, total_price, status, created_at, updated_at)
                    VALUES ('TX-3', 'U1', 0, 0.00, 'created', NOW(), NOW())
                    """);
            throw new RuntimeException("Simulated crash");
        })).isInstanceOf(SQLException.class)
                .hasMessageContaining("Transaction failed");

        // INSERT должен откатиться
        try (Connection conn = dataSource.getConnection(); Statement stmt = conn.createStatement()) {
            ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM orders_projection WHERE order_id = 'TX-3'");
            rs.next();
            assertThat(rs.getInt(1)).isEqualTo(0);
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    @Test
    void shouldHandleProjectionAndOffsetAtomically() throws Exception {
        // Проверяем, что проекция и offset сохраняются атомарно
        txManager.executeInTransaction(conn -> {
            conn.createStatement().execute("""
                    INSERT INTO orders_projection (order_id, user_id, items_count, total_price, status, created_at, updated_at)
                    VALUES ('TX-4', 'U1', 2, 100.00, 'paid', NOW(), NOW())
                    """);
            conn.createStatement().execute("""
                    INSERT INTO consumer_offsets (topic, partition, offset_val) VALUES ('events', 0, 42)
                    ON CONFLICT (topic, partition) DO UPDATE SET offset_val = EXCLUDED.offset_val
                    """);
        });

        try (Connection conn = dataSource.getConnection(); Statement stmt = conn.createStatement()) {
            ResultSet rs1 = stmt.executeQuery("SELECT status FROM orders_projection WHERE order_id = 'TX-4'");
            assertThat(rs1.next()).isTrue();
            assertThat(rs1.getString("status")).isEqualTo("paid");

            ResultSet rs2 = stmt.executeQuery("SELECT offset_val FROM consumer_offsets WHERE topic = 'events' AND partition = 0");
            assertThat(rs2.next()).isTrue();
            assertThat(rs2.getLong("offset_val")).isEqualTo(42);
        }
    }
}
