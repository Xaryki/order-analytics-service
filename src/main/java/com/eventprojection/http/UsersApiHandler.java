package com.eventprojection.http;

import com.eventprojection.query.UserStatsQueryService;
import com.eventprojection.query.UserStatsView;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Optional;

import static com.eventprojection.http.JsonResponses.sendError;
import static com.eventprojection.http.JsonResponses.sendJson;

/**
 * HTTP handler для read-only API над {@code user_stats}:
 * {@code GET /users/{id}/stats}.
 */
public class UsersApiHandler implements HttpHandler {

    private static final Logger log = LoggerFactory.getLogger(UsersApiHandler.class);

    private final UserStatsQueryService service;

    public UsersApiHandler(UserStatsQueryService service) {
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
            // Ожидаем /users/{id}/stats
            String tail = path.substring("/users".length());
            if (tail.startsWith("/")) {
                tail = tail.substring(1);
            }
            int slash = tail.indexOf('/');
            if (slash < 0 || !tail.substring(slash + 1).equals("stats")) {
                sendError(exchange, 404, "Unknown path: " + path);
                return;
            }
            String userId = tail.substring(0, slash);
            if (userId.isEmpty()) {
                sendError(exchange, 400, "userId is required");
                return;
            }

            Optional<UserStatsView> stats = service.findByUserId(userId);
            if (stats.isPresent()) {
                sendJson(exchange, 200, stats.get());
            } else {
                sendError(exchange, 404, "User stats not found: " + userId);
            }
        } catch (Exception e) {
            log.error("Error handling {} {}: {}",
                    exchange.getRequestMethod(), exchange.getRequestURI(), e.getMessage(), e);
            sendError(exchange, 500, "Internal error");
        }
    }
}
