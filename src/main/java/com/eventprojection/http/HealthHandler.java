package com.eventprojection.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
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
 * Простейший health check: проверяет доступность PostgreSQL через
 * {@link Connection#isValid(int)} и возвращает JSON со статусом.
 */
public class HealthHandler implements HttpHandler {

    private static final Logger log = LoggerFactory.getLogger(HealthHandler.class);

    private final DataSource dataSource;

    public HealthHandler(DataSource dataSource) {
        this.dataSource = dataSource;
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
        sendJson(exchange, dbOk ? 200 : 503, body);
    }
}
