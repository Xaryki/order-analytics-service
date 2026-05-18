package com.eventprojection.http;

import com.eventprojection.metrics.AppMetrics;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.zaxxer.hikari.HikariDataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.io.IOException;
import java.sql.Connection;
import java.util.LinkedHashMap;
import java.util.Map;

import static com.eventprojection.http.JsonResponses.sendError;
import static com.eventprojection.http.JsonResponses.sendJson;

/**
 * {@code GET /health} — JSON со статусом сервиса:
 * <ul>
 *   <li>{@code status} — общая оценка (healthy / degraded / unhealthy);</li>
 *   <li>{@code database} — up / down (проверка через {@link Connection#isValid});</li>
 *   <li>{@code pool} — занятые/свободные/общие соединения HikariCP (если есть);</li>
 *   <li>{@code consumerLag} — текущее отставание от Kafka.</li>
 * </ul>
 */
public class HealthHandler implements HttpHandler {

    private static final Logger log = LoggerFactory.getLogger(HealthHandler.class);

    private final DataSource dataSource;
    private final AppMetrics metrics;

    public HealthHandler(DataSource dataSource) {
        this(dataSource, null);
    }

    public HealthHandler(DataSource dataSource, AppMetrics metrics) {
        this.dataSource = dataSource;
        this.metrics = metrics;
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        if (!"GET".equals(exchange.getRequestMethod())) {
            sendError(exchange, 405, "Method not allowed");
            return;
        }

        Map<String, Object> body = new LinkedHashMap<>();
        boolean dbOk;
        try (Connection conn = dataSource.getConnection()) {
            dbOk = conn.isValid(1);
        } catch (Exception e) {
            log.warn("Health check: DB unavailable: {}", e.getMessage());
            dbOk = false;
        }
        body.put("status", dbOk ? "healthy" : "unhealthy");
        body.put("database", dbOk ? "up" : "down");

        if (dataSource instanceof HikariDataSource hds && hds.getHikariPoolMXBean() != null) {
            Map<String, Object> pool = new LinkedHashMap<>();
            pool.put("active", hds.getHikariPoolMXBean().getActiveConnections());
            pool.put("idle", hds.getHikariPoolMXBean().getIdleConnections());
            pool.put("total", hds.getHikariPoolMXBean().getTotalConnections());
            pool.put("max", hds.getMaximumPoolSize());
            body.put("pool", pool);
        }

        if (metrics != null) {
            body.put("consumerLag", metrics.consumerLag());
        }

        sendJson(exchange, dbOk ? 200 : 503, body);
    }
}
