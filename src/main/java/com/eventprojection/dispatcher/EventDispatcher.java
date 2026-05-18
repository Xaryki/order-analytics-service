package com.eventprojection.dispatcher;

import com.eventprojection.degradation.DegradationController;
import com.eventprojection.degradation.DegradationMode;
import com.eventprojection.deserializer.EventDeserializationException;
import com.eventprojection.deserializer.EventDeserializer;
import com.eventprojection.event.DomainEvent;
import com.eventprojection.event.ItemAdded;
import com.eventprojection.handler.ProjectionHandler;
import com.eventprojection.metrics.AppMetrics;
import com.eventprojection.offset.OffsetStore;
import com.eventprojection.resilience.CircuitBreakerFactory;
import com.eventprojection.resilience.RetryPolicy;
import com.eventprojection.transaction.TransactionManager;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.micrometer.core.instrument.Timer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Диспетчер событий: десериализация, маршрутизация по handler'ам, транзакционная запись.
 * <p>
 * ЛР 3 — exactly-once: handler'ы и offset пишутся в одной SQL-транзакции.<br>
 * ЛР 4 — retry + circuit breaker.<br>
 * ЛР 6 — метрики + MDC.<br>
 * ЛР 7 — режимы деградации:
 * <ul>
 *   <li>{@code NORMAL} — обычная поштучная обработка;</li>
 *   <li>{@code BATCH} — несколько событий одной партиции пишутся в одной транзакции
 *       (см. {@link #dispatchBatch(List)});</li>
 *   <li>{@code PRIORITY_DROP} — ItemAdded пропускается (offset продвигается),
 *       критичные события (статусы, отмена) обрабатываются;</li>
 *   <li>{@code SAMPLING} — обрабатывается каждое N-ое событие, остальные дропаются.</li>
 * </ul>
 */
public class EventDispatcher {

    private static final Logger log = LoggerFactory.getLogger(EventDispatcher.class);

    private final EventDeserializer deserializer;
    private final List<ProjectionHandler> handlers;
    private final TransactionManager transactionManager;
    private final OffsetStore offsetStore;
    private final RetryPolicy retryPolicy;
    private final CircuitBreaker circuitBreaker;
    private final AppMetrics metrics;
    private final DegradationController degradationController;
    private final AtomicLong samplingCounter = new AtomicLong(0);

    public enum DispatchResult {
        PROCESSED,
        POISON_PILL_SKIPPED,
        DEGRADATION_DROPPED
    }

    public EventDispatcher(EventDeserializer deserializer,
                           List<ProjectionHandler> handlers,
                           TransactionManager transactionManager,
                           OffsetStore offsetStore,
                           RetryPolicy retryPolicy,
                           CircuitBreaker circuitBreaker,
                           AppMetrics metrics,
                           DegradationController degradationController) {
        this.deserializer = deserializer;
        this.handlers = handlers;
        this.transactionManager = transactionManager;
        this.offsetStore = offsetStore;
        this.retryPolicy = retryPolicy;
        this.circuitBreaker = circuitBreaker;
        this.metrics = metrics;
        this.degradationController = degradationController;
    }

    public EventDispatcher(EventDeserializer deserializer,
                           List<ProjectionHandler> handlers,
                           TransactionManager transactionManager,
                           OffsetStore offsetStore,
                           RetryPolicy retryPolicy,
                           CircuitBreaker circuitBreaker,
                           AppMetrics metrics) {
        this(deserializer, handlers, transactionManager, offsetStore,
                retryPolicy, circuitBreaker, metrics, null);
    }

    public EventDispatcher(EventDeserializer deserializer,
                           List<ProjectionHandler> handlers,
                           TransactionManager transactionManager,
                           OffsetStore offsetStore,
                           RetryPolicy retryPolicy,
                           CircuitBreaker circuitBreaker) {
        this(deserializer, handlers, transactionManager, offsetStore,
                retryPolicy, circuitBreaker, new AppMetrics(), null);
    }

    /**
     * Конструктор без resilience — для тестов уровня ЛР 1-3.
     */
    public EventDispatcher(EventDeserializer deserializer,
                           List<ProjectionHandler> handlers,
                           TransactionManager transactionManager,
                           OffsetStore offsetStore) {
        this(deserializer, handlers, transactionManager, offsetStore,
                RetryPolicy.noRetry(), CircuitBreakerFactory.disabled("test-no-op"),
                new AppMetrics(), null);
    }

    public CircuitBreaker circuitBreaker() {
        return circuitBreaker;
    }

    public AppMetrics metrics() {
        return metrics;
    }

    public DegradationController degradationController() {
        return degradationController;
    }

    public DispatchResult dispatch(ConsumerRecord<String, String> record)
            throws SQLException, CallNotPermittedException {
        Timer.Sample latencySample = Timer.start(metrics.meterRegistry());
        MDC.put("partition", String.valueOf(record.partition()));
        MDC.put("offset", String.valueOf(record.offset()));
        try {
            DomainEvent event;
            try {
                event = deserializer.deserialize(record.value());
            } catch (EventDeserializationException e) {
                log.error("Failed to deserialize event: partition={}, offset={}, error={}",
                        record.partition(), record.offset(), e.getMessage());
                advanceOffsetForPoisonPill(record);
                metrics.eventsPoisonPill().increment();
                return DispatchResult.POISON_PILL_SKIPPED;
            }

            MDC.put("eventType", event.getClass().getSimpleName());
            MDC.put("orderId", event.orderId());

            DegradationMode mode = currentMode();
            if (shouldDropForDegradation(event, mode)) {
                advanceOffsetOnly(record);
                metrics.eventsDropped().increment();
                log.debug("Event dropped due to degradation mode={}: type={}, orderId={}",
                        mode, event.getClass().getSimpleName(), event.orderId());
                return DispatchResult.DEGRADATION_DROPPED;
            }

            try {
                executeResilient(() -> applyEventInTransaction(event, record));
            } catch (SQLException | CallNotPermittedException e) {
                metrics.eventsFailed().increment();
                throw e;
            }

            metrics.eventsProcessed().increment();
            return DispatchResult.PROCESSED;
        } finally {
            latencySample.stop(metrics.projectionLatency());
            MDC.remove("partition");
            MDC.remove("offset");
            MDC.remove("eventType");
            MDC.remove("orderId");
        }
    }

    /**
     * Обрабатывает batch записей одной партиции в одной транзакции.
     * Используется в режиме {@code BATCH} для снижения overhead BEGIN/COMMIT.
     * <p>
     * Poison pill записи продвигают offset без применения handler'ов;
     * остальные применяются последовательно в той же транзакции.
     */
    public void dispatchBatch(List<ConsumerRecord<String, String>> records)
            throws SQLException, CallNotPermittedException {
        if (records.isEmpty()) {
            return;
        }

        List<ParsedRecord> parsed = new ArrayList<>(records.size());
        for (ConsumerRecord<String, String> record : records) {
            try {
                DomainEvent event = deserializer.deserialize(record.value());
                parsed.add(new ParsedRecord(record, event));
            } catch (EventDeserializationException e) {
                log.error("Failed to deserialize event in batch: partition={}, offset={}, error={}",
                        record.partition(), record.offset(), e.getMessage());
                parsed.add(new ParsedRecord(record, null));
                metrics.eventsPoisonPill().increment();
            }
        }

        Timer.Sample latencySample = Timer.start(metrics.meterRegistry());
        try {
            executeResilient(() -> transactionManager.executeInTransaction(connection -> {
                for (ParsedRecord pr : parsed) {
                    if (pr.event != null) {
                        applyHandlers(pr.event, connection);
                    }
                    offsetStore.saveOffset(
                            pr.record.topic(),
                            pr.record.partition(),
                            pr.record.offset() + 1,
                            connection);
                }
            }));
        } catch (SQLException | CallNotPermittedException e) {
            metrics.eventsFailed().increment(records.size());
            throw e;
        } finally {
            latencySample.stop(metrics.projectionLatency());
        }

        int processed = (int) parsed.stream().filter(p -> p.event != null).count();
        metrics.eventsProcessed().increment(processed);
    }

    private boolean shouldDropForDegradation(DomainEvent event, DegradationMode mode) {
        return switch (mode) {
            case NORMAL, BATCH -> false;
            case PRIORITY_DROP -> event instanceof ItemAdded;
            case SAMPLING -> {
                int factor = degradationController.samplingFactor();
                long n = samplingCounter.incrementAndGet();
                yield n % factor != 0;
            }
        };
    }

    private DegradationMode currentMode() {
        return degradationController == null ? DegradationMode.NORMAL : degradationController.currentMode();
    }

    private void applyEventInTransaction(DomainEvent event,
                                         ConsumerRecord<String, String> record) throws SQLException {
        transactionManager.executeInTransaction(connection -> {
            applyHandlers(event, connection);
            offsetStore.saveOffset(
                    record.topic(),
                    record.partition(),
                    record.offset() + 1,
                    connection
            );
        });
    }

    private void applyHandlers(DomainEvent event, Connection connection) throws SQLException {
        boolean primaryApplied = false;
        for (ProjectionHandler handler : handlers) {
            if (!handler.supports(event)) {
                continue;
            }
            if (handler.requiresAppliedPrimaryHandler() && !primaryApplied) {
                continue;
            }
            var result = handler.handle(event, connection);
            if (handler.isPrimaryHandler()) {
                primaryApplied = result.applied();
            }
        }
    }

    private void advanceOffsetForPoisonPill(ConsumerRecord<String, String> record)
            throws SQLException, CallNotPermittedException {
        advanceOffsetOnly(record);
    }

    private void advanceOffsetOnly(ConsumerRecord<String, String> record)
            throws SQLException, CallNotPermittedException {
        executeResilient(() -> transactionManager.executeInTransaction(connection ->
                offsetStore.saveOffset(record.topic(), record.partition(), record.offset() + 1, connection)
        ));
    }

    private void executeResilient(SqlAction action) throws SQLException, CallNotPermittedException {
        try {
            retryPolicy.executeRunnable(() -> circuitBreaker.executeCallable(() -> {
                action.run();
                return null;
            }));
        } catch (CallNotPermittedException e) {
            throw e;
        } catch (SQLException e) {
            throw e;
        } catch (Exception e) {
            Throwable cause = e.getCause();
            if (cause instanceof SQLException sqlCause) {
                throw sqlCause;
            }
            if (cause instanceof CallNotPermittedException cnpe) {
                throw cnpe;
            }
            throw new SQLException("Unexpected failure in dispatcher", e);
        }
    }

    @FunctionalInterface
    private interface SqlAction {
        void run() throws SQLException;
    }

    private record ParsedRecord(ConsumerRecord<String, String> record, DomainEvent event) {
    }
}
