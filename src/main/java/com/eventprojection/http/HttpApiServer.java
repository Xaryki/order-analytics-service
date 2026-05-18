package com.eventprojection.http;

import com.eventprojection.query.OrderQueryService;
import com.eventprojection.query.UserStatsQueryService;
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
 * <p>
 * Каждый запрос обрабатывается в своём <b>virtual thread</b>, поэтому
 * блокирующие JDBC-запросы внутри handler'ов не съедают платформенные потоки.
 * <p>
 * Маршруты:
 * <ul>
 *   <li>{@code GET /orders} — список заказов (фильтры: {@code status}, {@code user}, {@code limit})</li>
 *   <li>{@code GET /orders/{id}} — детали одного заказа</li>
 *   <li>{@code GET /users/{id}/stats} — статистика пользователя</li>
 *   <li>{@code GET /health} — статус сервиса</li>
 * </ul>
 */
public class HttpApiServer {

    private static final Logger log = LoggerFactory.getLogger(HttpApiServer.class);

    private final HttpServer server;
    private final ExecutorService executor;

    public HttpApiServer(int port, DataSource dataSource) throws IOException {
        this(port, new OrderQueryService(dataSource), new UserStatsQueryService(dataSource), dataSource);
    }

    public HttpApiServer(int port,
                         OrderQueryService orderQueryService,
                         UserStatsQueryService userStatsQueryService,
                         DataSource dataSource) throws IOException {
        this.server = HttpServer.create(new InetSocketAddress(port), 0);
        this.executor = Executors.newVirtualThreadPerTaskExecutor();
        server.setExecutor(executor);
        server.createContext("/orders", new OrdersApiHandler(orderQueryService));
        server.createContext("/users", new UsersApiHandler(userStatsQueryService));
        server.createContext("/health", new HealthHandler(dataSource));
    }

    public void start() {
        server.start();
        log.info("HTTP API server started on port {}", port());
    }

    /**
     * Останавливает сервер с указанным таймаутом ожидания текущих запросов.
     */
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
