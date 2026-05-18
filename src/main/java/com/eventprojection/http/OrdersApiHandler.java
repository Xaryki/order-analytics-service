package com.eventprojection.http;

import com.eventprojection.query.OrderQueryService;
import com.eventprojection.query.OrderView;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.eventprojection.http.JsonResponses.sendError;
import static com.eventprojection.http.JsonResponses.sendJson;

/**
 * HTTP handler для read-only API над {@code orders_projection}:
 * <ul>
 *   <li>{@code GET /orders} — список с фильтрацией по {@code status} и {@code user};</li>
 *   <li>{@code GET /orders/{id}} — детали одного заказа.</li>
 * </ul>
 */
public class OrdersApiHandler implements HttpHandler {

    private static final Logger log = LoggerFactory.getLogger(OrdersApiHandler.class);
    private static final int DEFAULT_LIMIT = 100;
    private static final int MAX_LIMIT = 500;

    private final OrderQueryService service;

    public OrdersApiHandler(OrderQueryService service) {
        this.service = service;
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        try {
            if (!"GET".equals(exchange.getRequestMethod())) {
                sendError(exchange, 405, "Method not allowed");
                return;
            }

            String path = exchange.getRequestURI().getPath();
            // Path-варианты: /orders, /orders/, /orders/{id}
            String tail = path.substring("/orders".length());
            if (tail.startsWith("/")) {
                tail = tail.substring(1);
            }

            if (tail.isEmpty()) {
                handleList(exchange);
            } else {
                handleOne(exchange, tail);
            }
        } catch (Exception e) {
            log.error("Error handling {} {}: {}",
                    exchange.getRequestMethod(), exchange.getRequestURI(), e.getMessage(), e);
            sendError(exchange, 500, "Internal error");
        }
    }

    private void handleOne(HttpExchange exchange, String orderId) throws Exception {
        Optional<OrderView> order = service.findById(orderId);
        if (order.isPresent()) {
            sendJson(exchange, 200, order.get());
        } else {
            sendError(exchange, 404, "Order not found: " + orderId);
        }
    }

    private void handleList(HttpExchange exchange) throws Exception {
        Map<String, String> params = parseQuery(exchange.getRequestURI().getQuery());
        String status = params.get("status");
        String user = params.get("user");
        int limit = parseLimit(params.get("limit"));

        List<OrderView> orders = service.list(status, user, limit);
        sendJson(exchange, 200, orders);
    }

    private static int parseLimit(String raw) {
        if (raw == null || raw.isBlank()) {
            return DEFAULT_LIMIT;
        }
        try {
            int v = Integer.parseInt(raw);
            if (v <= 0) return DEFAULT_LIMIT;
            return Math.min(v, MAX_LIMIT);
        } catch (NumberFormatException e) {
            return DEFAULT_LIMIT;
        }
    }

    static Map<String, String> parseQuery(String query) {
        if (query == null || query.isEmpty()) {
            return Map.of();
        }
        Map<String, String> result = new HashMap<>();
        for (String pair : query.split("&")) {
            int idx = pair.indexOf('=');
            if (idx < 0) {
                result.put(decode(pair), "");
            } else {
                result.put(decode(pair.substring(0, idx)), decode(pair.substring(idx + 1)));
            }
        }
        return result;
    }

    private static String decode(String s) {
        return URLDecoder.decode(s, StandardCharsets.UTF_8);
    }
}
