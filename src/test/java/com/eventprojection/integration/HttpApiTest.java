package com.eventprojection.integration;

import com.eventprojection.http.HttpApiServer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * ЛР 5: интеграционные тесты HTTP API.
 * Заполняем витрину напрямую в БД (не через Kafka), запускаем HTTP-сервер
 * и проверяем эндпоинты GET /orders, /orders/{id}, /users/{id}/stats, /health
 * — в том числе под параллельной нагрузкой.
 */
@Testcontainers
@Tag("integration")
class HttpApiTest {

    private static final ObjectMapper MAPPER = new ObjectMapper().registerModule(new JavaTimeModule());

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("test")
            .withUsername("test")
            .withPassword("test");

    private HikariDataSource dataSource;
    private HttpApiServer server;
    private HttpClient client;
    private String baseUrl;

    @BeforeEach
    void setUp() throws Exception {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(postgres.getJdbcUrl());
        config.setUsername(postgres.getUsername());
        config.setPassword(postgres.getPassword());
        config.setMaximumPoolSize(20);
        dataSource = new HikariDataSource(config);

        String sql = new String(
                getClass().getResourceAsStream("/db/init.sql").readAllBytes(),
                StandardCharsets.UTF_8);
        try (Connection conn = dataSource.getConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute(sql);
            stmt.execute("DELETE FROM orders_projection");
            stmt.execute("DELETE FROM user_stats");
            seed(stmt);
        }

        server = new HttpApiServer(0, dataSource); // 0 = свободный порт
        server.start();
        baseUrl = "http://localhost:" + server.port();
        client = HttpClient.newHttpClient();
    }

    @AfterEach
    void tearDown() {
        if (server != null) server.stop(0);
        if (dataSource != null) dataSource.close();
    }

    @Test
    void shouldReturnOrderById() throws Exception {
        HttpResponse<String> response = get("/orders/ORD-1");
        assertThat(response.statusCode()).isEqualTo(200);

        JsonNode body = MAPPER.readTree(response.body());
        assertThat(body.get("orderId").asText()).isEqualTo("ORD-1");
        assertThat(body.get("userId").asText()).isEqualTo("U1");
        assertThat(body.get("status").asText()).isEqualTo("delivered");
        assertThat(body.get("itemsCount").asInt()).isEqualTo(2);
        assertThat(body.get("totalPrice").asDouble()).isEqualTo(150.00);
    }

    @Test
    void shouldReturn404ForUnknownOrder() throws Exception {
        HttpResponse<String> response = get("/orders/UNKNOWN");
        assertThat(response.statusCode()).isEqualTo(404);
    }

    @Test
    void shouldFilterOrdersByStatus() throws Exception {
        HttpResponse<String> response = get("/orders?status=paid");
        assertThat(response.statusCode()).isEqualTo(200);

        JsonNode body = MAPPER.readTree(response.body());
        assertThat(body.isArray()).isTrue();
        assertThat(body.size()).isEqualTo(1);
        assertThat(body.get(0).get("orderId").asText()).isEqualTo("ORD-2");
    }

    @Test
    void shouldFilterOrdersByUser() throws Exception {
        HttpResponse<String> response = get("/orders?user=U1");
        assertThat(response.statusCode()).isEqualTo(200);

        JsonNode body = MAPPER.readTree(response.body());
        assertThat(body.isArray()).isTrue();
        assertThat(body.size()).isEqualTo(2);
        List<String> ids = new ArrayList<>();
        body.forEach(n -> ids.add(n.get("orderId").asText()));
        assertThat(ids).containsExactlyInAnyOrder("ORD-1", "ORD-2");
    }

    @Test
    void shouldReturnUserStats() throws Exception {
        HttpResponse<String> response = get("/users/U1/stats");
        assertThat(response.statusCode()).isEqualTo(200);

        JsonNode body = MAPPER.readTree(response.body());
        assertThat(body.get("userId").asText()).isEqualTo("U1");
        assertThat(body.get("totalOrders").asInt()).isEqualTo(2);
        assertThat(body.get("totalSpent").asDouble()).isEqualTo(250.00);
        assertThat(body.get("cancelled").asInt()).isEqualTo(0);
    }

    @Test
    void shouldReturn404ForUnknownUser() throws Exception {
        HttpResponse<String> response = get("/users/UNKNOWN/stats");
        assertThat(response.statusCode()).isEqualTo(404);
    }

    @Test
    void shouldRespondHealthy() throws Exception {
        HttpResponse<String> response = get("/health");
        assertThat(response.statusCode()).isEqualTo(200);
        JsonNode body = MAPPER.readTree(response.body());
        assertThat(body.get("status").asText()).isEqualTo("healthy");
    }

    @Test
    void shouldServeManyConcurrentRequests() throws Exception {
        int concurrency = 100;
        ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
        try {
            List<CompletableFuture<HttpResponse<String>>> futures = new ArrayList<>();
            for (int i = 0; i < concurrency; i++) {
                String path = (i % 2 == 0) ? "/orders/ORD-1" : "/users/U1/stats";
                futures.add(CompletableFuture.supplyAsync(() -> {
                    try {
                        return get(path);
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                }, executor));
            }
            for (CompletableFuture<HttpResponse<String>> f : futures) {
                HttpResponse<String> r = f.get();
                assertThat(r.statusCode()).isEqualTo(200);
            }
        } finally {
            executor.close();
        }
    }

    private HttpResponse<String> get(String path) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create(baseUrl + path)).GET().build();
        return client.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    private static void seed(Statement stmt) throws Exception {
        stmt.execute("""
                INSERT INTO orders_projection (order_id, user_id, items_count, total_price, status, created_at, updated_at)
                VALUES
                  ('ORD-1', 'U1', 2, 150.00, 'delivered', '2024-01-01T10:00:00Z', '2024-01-01T11:00:00Z'),
                  ('ORD-2', 'U1', 1, 100.00, 'paid',      '2024-01-02T10:00:00Z', '2024-01-02T11:00:00Z'),
                  ('ORD-3', 'U2', 3, 300.00, 'delivered', '2024-01-03T10:00:00Z', '2024-01-03T11:00:00Z')
                """);
        stmt.execute("""
                INSERT INTO user_stats (user_id, total_orders, total_spent, cancelled, last_order_at)
                VALUES
                  ('U1', 2, 250.00, 0, '2024-01-02T11:00:00Z'),
                  ('U2', 1, 300.00, 0, '2024-01-03T11:00:00Z')
                """);
    }
}
