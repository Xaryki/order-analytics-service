package com.eventprojection.dispatcher;

import javax.sql.DataSource;
import java.io.PrintWriter;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.logging.Logger;

/**
 * Stub DataSource that returns a no-op connection for unit tests.
 */
class StubDataSource implements DataSource {

    @Override
    public Connection getConnection() throws SQLException {
        return new StubConnection();
    }

    @Override
    public Connection getConnection(String username, String password) throws SQLException {
        return new StubConnection();
    }

    @Override public PrintWriter getLogWriter() { return null; }
    @Override public void setLogWriter(PrintWriter out) {}
    @Override public void setLoginTimeout(int seconds) {}
    @Override public int getLoginTimeout() { return 0; }
    @Override public Logger getParentLogger() { return Logger.getLogger("stub"); }
    @Override public <T> T unwrap(Class<T> iface) { return null; }
    @Override public boolean isWrapperFor(Class<?> iface) { return false; }
}
