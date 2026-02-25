package com.eventprojection.transaction;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;

/**
 * Менеджер транзакций: оборачивает обновление проекции и сохранение offset'а
 * в одну SQL-транзакцию (BEGIN -> UPDATE projection -> UPDATE offset -> COMMIT).
 * <p>
 * Обеспечивает exactly-once семантику: если транзакция не зафиксирована,
 * при рестарте offset не сдвинется и событие будет обработано повторно.
 */
public class TransactionManager {

    private static final Logger log = LoggerFactory.getLogger(TransactionManager.class);

    private final DataSource dataSource;

    public TransactionManager(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    /**
     * Выполняет работу внутри одной SQL-транзакции.
     * Connection передаётся в work, autoCommit выключен.
     * При успехе — commit, при ошибке — rollback.
     */
    public void executeInTransaction(TransactionalWork work) throws SQLException {
        Connection connection = dataSource.getConnection();
        try {
            connection.setAutoCommit(false);
            work.execute(connection);
            connection.commit();
        } catch (SQLException e) {
            rollbackQuietly(connection);
            throw e;
        } catch (Exception e) {
            rollbackQuietly(connection);
            throw new SQLException("Transaction failed", e);
        } finally {
            closeQuietly(connection);
        }
    }

    private void rollbackQuietly(Connection connection) {
        try {
            if (connection != null && !connection.isClosed()) {
                connection.rollback();
                log.debug("Transaction rolled back");
            }
        } catch (SQLException e) {
            log.error("Failed to rollback transaction: {}", e.getMessage(), e);
        }
    }

    private void closeQuietly(Connection connection) {
        try {
            if (connection != null && !connection.isClosed()) {
                connection.setAutoCommit(true);
                connection.close();
            }
        } catch (SQLException e) {
            log.error("Failed to close connection: {}", e.getMessage(), e);
        }
    }

    /**
     * Функциональный интерфейс для работы внутри транзакции.
     */
    @FunctionalInterface
    public interface TransactionalWork {
        void execute(Connection connection) throws Exception;
    }
}
