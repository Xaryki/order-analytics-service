package com.eventprojection.http;

import com.eventprojection.metrics.AppMetrics;
import com.eventprojection.query.OrderQueryService;
import com.eventprojection.query.UserStatsQueryService;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * HTTP API сервер на встроенном {@code com.sun.net.httpserver.HttpServer}.
 * Virtual thread per request.
 * <p>
 * Маршруты:
 * <ul>
 *   <li>{@code GET /orders} — список заказов (фильтры status, user, limit)</li>
 *   <li>{@code GET /orders/{id}} — детали одного заказа</li>
 *   <li>{@code GET /users/{id}/stats} — статистика пользователя</li>
 *   <li>{@code GET /health} — статус сервиса (DB up, pool, consumer lag)</li>
 *   <li>{@code GET /metrics} — экспорт метрик в формате Prometheus</li>
 * </ul>
 */
public class HttpApiServer {

    private static final Logger log = LoggerFactory.getLogger(HttpApiServer.class);

    private final HttpServer server;
    private final ExecutorService executor;

    public HttpApiServer(int port, DataSource dataSource, AppMetrics metrics) throws IOException {
        this(port,
                new OrderQueryService(dataSource),
                new UserStatsQueryService(dataSource),
                dataSource,
                metrics);
    }

    /**
     * Convenience-конструктор для тестов уровня ЛР 5 (без явных метрик).
     */
    public HttpApiServer(int port, DataSource dataSource) throws IOException {
        this(port, dataSource, new AppMetrics());
    }

    public HttpApiServer(int port,
                         OrderQueryService orderQueryService,
                         UserStatsQueryService userStatsQueryService,
                         DataSource dataSource,
                         AppMetrics metrics) throws IOException {
        this.server = HttpServer.create(new InetSocketAddress(port), 0);
        this.executor = Executors.newVirtualThreadPerTaskExecutor();
        server.setExecutor(executor);

        server.createContext("/orders", metered(new OrdersApiHandler(orderQueryService), metrics));
        server.createContext("/users", metered(new UsersApiHandler(userStatsQueryService), metrics));
        server.createContext("/health", metered(new HealthHandler(dataSource, metrics), metrics));
        // /metrics не оборачиваем в MeteredHandler — иначе self-измерение портит latency
        server.createContext("/metrics", new MetricsHandler(metrics));
    }

    private static HttpHandler metered(HttpHandler delegate, AppMetrics metrics) {
        return new MeteredHandler(delegate, metrics);
    }

    public void start() {
        server.start();
        log.info("HTTP API server started on port {}", port());
    }

    public void stop(int gracefulSeconds) {
        log.info("HTTP API server stopping (graceful timeout {}s)...", gracefulSeconds);
        server.stop(gracefulSeconds);
        executor.shutdown();
        log.info("HTTP API server stopped");
    }

    public int port() {
        return server.getAddress().getPort();
    }
}
