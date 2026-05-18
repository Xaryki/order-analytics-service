package com.eventprojection.metrics;

import com.eventprojection.degradation.DegradationController;
import com.zaxxer.hikari.HikariDataSource;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Бандл всех Micrometer-метрик сервиса. Один экземпляр создаётся в {@code App}
 * и инъектируется в ConsumerLoop, EventDispatcher и HTTP-слой.
 * <p>
 * Экспорт в формате Prometheus — через {@link #scrape()} (читается из
 * {@code GET /metrics}).
 */
public class AppMetrics {

    private final PrometheusMeterRegistry registry;

    private final Counter eventsConsumed;
    private final Counter eventsProcessed;
    private final Counter eventsFailed;
    private final Counter eventsPoisonPill;
    private final Counter eventsDropped;
    private final Timer projectionLatency;
    private final Timer httpRequests;
    private final AtomicLong consumerLag = new AtomicLong(0);

    public AppMetrics() {
        this.registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);

        this.eventsConsumed = Counter.builder("events.consumed")
                .description("Количество записей, прочитанных из Kafka")
                .register(registry);
        this.eventsProcessed = Counter.builder("events.processed")
                .description("Количество событий, успешно записанных в проекции")
                .register(registry);
        this.eventsFailed = Counter.builder("events.failed")
                .description("Количество событий с ошибкой обработки (после исчерпания retry)")
                .register(registry);
        this.eventsPoisonPill = Counter.builder("events.poison_pill")
                .description("Количество пропущенных битых событий (poison pill)")
                .register(registry);
        this.eventsDropped = Counter.builder("events.dropped")
                .description("Количество событий, пропущенных режимом деградации")
                .register(registry);
        this.projectionLatency = Timer.builder("projection.latency")
                .description("Время обработки одного события dispatcher'ом")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(registry);
        this.httpRequests = Timer.builder("http.requests")
                .description("Длительность HTTP-ответов")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(registry);

        Gauge.builder("consumer.lag", consumerLag, AtomicLong::get)
                .description("Суммарное отставание consumer'а от Kafka по всем партициям")
                .register(registry);
    }

    public void bindDataSource(HikariDataSource dataSource) {
        Gauge.builder("db.active.connections", dataSource,
                ds -> safeGauge(() -> ds.getHikariPoolMXBean().getActiveConnections()))
                .description("Занятые соединения в HikariCP")
                .register(registry);
        Gauge.builder("db.idle.connections", dataSource,
                ds -> safeGauge(() -> ds.getHikariPoolMXBean().getIdleConnections()))
                .description("Свободные соединения в HikariCP")
                .register(registry);
        Gauge.builder("db.pool.size", dataSource,
                ds -> safeGauge(() -> ds.getHikariPoolMXBean().getTotalConnections()))
                .description("Текущий размер пула HikariCP")
                .register(registry);
    }

    public void bindCircuitBreaker(CircuitBreaker circuitBreaker) {
        Gauge.builder("circuit.breaker.state", circuitBreaker, AppMetrics::mapCircuitBreakerState)
                .description("Состояние circuit breaker: 0=CLOSED, 1=HALF_OPEN, 2=OPEN")
                .register(registry);
    }

    public void bindDegradationController(DegradationController controller) {
        Gauge.builder("degradation.mode", controller, c -> c.currentMode().ordinal())
                .description("Текущий режим деградации: 0=NORMAL, 1=BATCH, 2=PRIORITY_DROP, 3=SAMPLING")
                .register(registry);
        Gauge.builder("degradation.mode_changes", controller, DegradationController::modeChanges)
                .description("Накопленное число переключений режима")
                .register(registry);
    }

    public Counter eventsConsumed() {
        return eventsConsumed;
    }

    public Counter eventsProcessed() {
        return eventsProcessed;
    }

    public Counter eventsFailed() {
        return eventsFailed;
    }

    public Counter eventsPoisonPill() {
        return eventsPoisonPill;
    }

    public Counter eventsDropped() {
        return eventsDropped;
    }

    public Timer projectionLatency() {
        return projectionLatency;
    }

    public Timer httpRequests() {
        return httpRequests;
    }

    public void setConsumerLag(long lag) {
        consumerLag.set(lag);
    }

    public long consumerLag() {
        return consumerLag.get();
    }

    public PrometheusMeterRegistry registry() {
        return registry;
    }

    public MeterRegistry meterRegistry() {
        return registry;
    }

    /**
     * Дамп всех метрик в формате Prometheus / OpenMetrics.
     */
    public String scrape() {
        return registry.scrape();
    }

    private static double mapCircuitBreakerState(CircuitBreaker cb) {
        return switch (cb.getState()) {
            case CLOSED -> 0.0;
            case HALF_OPEN -> 1.0;
            case OPEN -> 2.0;
            case FORCED_OPEN -> 3.0;
            case DISABLED -> -1.0;
            case METRICS_ONLY -> -2.0;
        };
    }

    private static double safeGauge(java.util.function.IntSupplier supplier) {
        try {
            return supplier.getAsInt();
        } catch (Exception e) {
            return Double.NaN;
        }
    }
}
