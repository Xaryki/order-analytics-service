package com.eventprojection.offset;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.*;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Интеграционные тесты PostgresOffsetStore:
 * - чтение/запись offset'ов
 * - UPSERT (обновление существующего offset'а)
 * - возврат -1 для несуществующей записи
 */
@Testcontainers
@Tag("integration")
class PostgresOffsetStoreTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("test")
            .withUsername("test")
            .withPassword("test");

    private HikariDataSource dataSource;
    private PostgresOffsetStore offsetStore;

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
            stmt.execute("DELETE FROM consumer_offsets");
        }

        offsetStore = new PostgresOffsetStore(dataSource);
    }

    @AfterEach
    void tearDown() {
        if (dataSource != null) dataSource.close();
    }

    @Test
    void shouldReturnMinusOneWhenNoOffsetStored() {
        long offset = offsetStore.getOffset("test-topic", 0);

        assertThat(offset).isEqualTo(-1);
    }

    @Test
    void shouldSaveAndReadOffset() throws Exception {
        try (Connection conn = dataSource.getConnection()) {
            conn.setAutoCommit(false);
            offsetStore.saveOffset("test-topic", 0, 42, conn);
            conn.commit();
        }

        long offset = offsetStore.getOffset("test-topic", 0);
        assertThat(offset).isEqualTo(42);
    }

    @Test
    void shouldUpdateExistingOffset() throws Exception {
        // Сохраняем первый offset
        try (Connection conn = dataSource.getConnection()) {
            conn.setAutoCommit(false);
            offsetStore.saveOffset("test-topic", 0, 10, conn);
            conn.commit();
        }

        // Обновляем offset (UPSERT)
        try (Connection conn = dataSource.getConnection()) {
            conn.setAutoCommit(false);
            offsetStore.saveOffset("test-topic", 0, 100, conn);
            conn.commit();
        }

        long offset = offsetStore.getOffset("test-topic", 0);
        assertThat(offset).isEqualTo(100);
    }

    @Test
    void shouldStoreOffsetsForDifferentPartitions() throws Exception {
        try (Connection conn = dataSource.getConnection()) {
            conn.setAutoCommit(false);
            offsetStore.saveOffset("test-topic", 0, 10, conn);
            offsetStore.saveOffset("test-topic", 1, 20, conn);
            offsetStore.saveOffset("test-topic", 2, 30, conn);
            conn.commit();
        }

        assertThat(offsetStore.getOffset("test-topic", 0)).isEqualTo(10);
        assertThat(offsetStore.getOffset("test-topic", 1)).isEqualTo(20);
        assertThat(offsetStore.getOffset("test-topic", 2)).isEqualTo(30);
    }

    @Test
    void shouldNotPersistOffsetOnRollback() throws Exception {
        try (Connection conn = dataSource.getConnection()) {
            conn.setAutoCommit(false);
            offsetStore.saveOffset("test-topic", 0, 99, conn);
            conn.rollback(); // Откат — offset не должен сохраниться
        }

        long offset = offsetStore.getOffset("test-topic", 0);
        assertThat(offset).isEqualTo(-1);
    }
}
