package com.eventprojection.offset;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;

/**
 * Реализация OffsetStore, хранящая offset'ы в таблице consumer_offsets PostgreSQL.
 * <p>
 * При чтении offset'а используется отдельное соединение из пула (getOffset вызывается при rebalance).
 * При записи offset'а используется соединение из текущей транзакции (saveOffset вызывается внутри TransactionManager).
 */
public class PostgresOffsetStore implements OffsetStore {

    private static final Logger log = LoggerFactory.getLogger(PostgresOffsetStore.class);

    private static final String SELECT_OFFSET = """
            SELECT offset_val FROM consumer_offsets
            WHERE topic = ? AND partition = ?
            """;

    private static final String UPSERT_OFFSET = """
            INSERT INTO consumer_offsets (topic, partition, offset_val)
            VALUES (?, ?, ?)
            ON CONFLICT (topic, partition)
            DO UPDATE SET offset_val = EXCLUDED.offset_val
            """;

    private final DataSource dataSource;

    public PostgresOffsetStore(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    @Override
    public long getOffset(String topic, int partition) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(SELECT_OFFSET)) {
            ps.setString(1, topic);
            ps.setInt(2, partition);
            ResultSet rs = ps.executeQuery();
            if (rs.next()) {
                long offset = rs.getLong("offset_val");
                log.debug("Read stored offset: topic={}, partition={}, offset={}", topic, partition, offset);
                return offset;
            }
            log.debug("No stored offset for: topic={}, partition={}", topic, partition);
            return -1;
        } catch (SQLException e) {
            log.error("Failed to read offset: topic={}, partition={}, error={}", topic, partition, e.getMessage(), e);
            throw new RuntimeException("Failed to read offset from database", e);
        }
    }

    @Override
    public void saveOffset(String topic, int partition, long offset, Connection connection) throws SQLException {
        try (PreparedStatement ps = connection.prepareStatement(UPSERT_OFFSET)) {
            ps.setString(1, topic);
            ps.setInt(2, partition);
            ps.setLong(3, offset);
            ps.executeUpdate();
        }
        log.debug("Saved offset: topic={}, partition={}, offset={}", topic, partition, offset);
    }
}
