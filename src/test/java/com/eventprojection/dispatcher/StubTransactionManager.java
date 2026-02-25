package com.eventprojection.dispatcher;

import com.eventprojection.transaction.TransactionManager;

import java.sql.SQLException;

/**
 * Stub TransactionManager для unit-тестов: выполняет работу
 * со StubConnection, без реальной транзакции.
 */
class StubTransactionManager extends TransactionManager {

    StubTransactionManager() {
        super(new StubDataSource());
    }

    @Override
    public void executeInTransaction(TransactionalWork work) throws SQLException {
        try {
            work.execute(new StubConnection());
        } catch (SQLException e) {
            throw e;
        } catch (Exception e) {
            throw new SQLException("Stub transaction failed", e);
        }
    }
}
