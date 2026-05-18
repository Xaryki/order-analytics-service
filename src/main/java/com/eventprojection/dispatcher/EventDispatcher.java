package com.eventprojection.dispatcher;

import com.eventprojection.deserializer.EventDeserializationException;
import com.eventprojection.deserializer.EventDeserializer;
import com.eventprojection.event.DomainEvent;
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

import java.sql.SQLException;
import java.util.List;

/**
 * Диспетчер событий: десериализация, маршрутизация по handler'ам, транзакционная запись.
 * <p>
 * ЛР 3 — exactly-once: handler'ы и offset пишутся в одной SQL-транзакции.<br>
 * ЛР 4 — устойчивость к сбоям БД: retry + circuit breaker.<br>
 * ЛР 6 — метрики (events.processed/failed/poison_pill, projection.latency) +
 * MDC для structured logging (partition, offset, eventType, orderId).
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

    public enum DispatchResult {
        PROCESSED,
        POISON_PILL_SKIPPED
    }

    public EventDispatcher(EventDeserializer deserializer,
                           List<ProjectionHandler> handlers,
                           TransactionManager transactionManager,
                           OffsetStore offsetStore,
                           RetryPolicy retryPolicy,
                           CircuitBreaker circuitBreaker,
                           AppMetrics metrics) {
        this.deserializer = deserializer;
        this.handlers = handlers;
        this.transactionManager = transactionManager;
        this.offsetStore = offsetStore;
        this.retryPolicy = retryPolicy;
        this.circuitBreaker = circuitBreaker;
        this.metrics = metrics;
    }

    public EventDispatcher(EventDeserializer deserializer,
                           List<ProjectionHandler> handlers,
                           TransactionManager transactionManager,
                           OffsetStore offsetStore,
                           RetryPolicy retryPolicy,
                           CircuitBreaker circuitBreaker) {
        this(deserializer, handlers, transactionManager, offsetStore,
                retryPolicy, circuitBreaker, new AppMetrics());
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
                new AppMetrics());
    }

    public CircuitBreaker circuitBreaker() {
        return circuitBreaker;
    }

    public AppMetrics metrics() {
        return metrics;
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
            log.debug("Dispatching event: type={}, orderId={}, partition={}, offset={}",
                    event.getClass().getSimpleName(), event.orderId(), record.partition(), record.offset());

            try {
                executeResilient(() -> applyEventInTransaction(event, record));
            } catch (SQLException | CallNotPermittedException e) {
                metrics.eventsFailed().increment();
                throw e;
            }

            metrics.eventsProcessed().increment();
            log.debug("Event processed: type={}, orderId={}, partition={}, offset={}",
                    event.getClass().getSimpleName(), event.orderId(), record.partition(), record.offset());
            return DispatchResult.PROCESSED;
        } finally {
            latencySample.stop(metrics.projectionLatency());
            MDC.remove("partition");
            MDC.remove("offset");
            MDC.remove("eventType");
            MDC.remove("orderId");
        }
    }

    private void applyEventInTransaction(DomainEvent event,
                                         ConsumerRecord<String, String> record) throws SQLException {
        transactionManager.executeInTransaction(connection -> {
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
            offsetStore.saveOffset(
                    record.topic(),
                    record.partition(),
                    record.offset() + 1,
                    connection
            );
        });
    }

    private void advanceOffsetForPoisonPill(ConsumerRecord<String, String> record)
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
}
