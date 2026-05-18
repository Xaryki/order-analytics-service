package com.eventprojection.http;

import com.eventprojection.metrics.AppMetrics;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;

/**
 * {@code GET /metrics} — экспорт всех зарегистрированных метрик в формате
 * Prometheus / OpenMetrics (для scrape'инга prometheus-сервером).
 */
public class MetricsHandler implements HttpHandler {

    private final AppMetrics metrics;

    public MetricsHandler(AppMetrics metrics) {
        this.metrics = metrics;
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        if (!"GET".equals(exchange.getRequestMethod())) {
            JsonResponses.sendError(exchange, 405, "Method not allowed");
            return;
        }
        byte[] body = metrics.scrape().getBytes(StandardCharsets.UTF_8);
        // Content-Type из спецификации Prometheus exposition v0.0.4
        exchange.getResponseHeaders().set("Content-Type",
                "text/plain; version=0.0.4; charset=utf-8");
        exchange.sendResponseHeaders(200, body.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(body);
        }
    }
}
