package com.eventprojection.dispatcher;

import com.eventprojection.deserializer.EventDeserializationException;
import com.eventprojection.deserializer.EventDeserializer;
import com.eventprojection.event.DomainEvent;
import com.eventprojection.handler.ProjectionHandler;
import com.eventprojection.offset.OffsetStore;
import com.eventprojection.resilience.CircuitBreakerFactory;
import com.eventprojection.resilience.RetryPolicy;
import com.eventprojection.transaction.TransactionManager;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.util.List;

/**
 * Диспетчер событий: десериализация, маршрутизация по handler'ам, транзакционная запись.
 * <p>
 * ЛР 3 — транзакционная exactly-once обработка: каждое событие пишется в БД и
 * фиксирует offset в одной SQL-транзакции.
 * <p>
 * ЛР 4 — устойчивость к сбоям БД: транзакция оборачивается в retry с
 * exponential backoff и circuit breaker. При исчерпании retry SQLException
 * пробрасывается наверх (consumer.loop останавливает обработку до восстановления).
 * При открытом CB бросается {@link CallNotPermittedException} без обращения к БД.
 */
public class EventDispatcher {

    private static final Logger log = LoggerFactory.getLogger(EventDispatcher.class);

    private final EventDeserializer deserializer;
    private final List<ProjectionHandler> handlers;
    private final TransactionManager transactionManager;
    private final OffsetStore offsetStore;
    private final RetryPolicy retryPolicy;
    private final CircuitBreaker circuitBreaker;

    public enum DispatchResult {
        PROCESSED,
        POISON_PILL_SKIPPED
    }

    public EventDispatcher(EventDeserializer deserializer,
                           List<ProjectionHandler> handlers,
                           TransactionManager transactionManager,
                           OffsetStore offsetStore,
                           RetryPolicy retryPolicy,
                           CircuitBreaker circuitBreaker) {
        this.deserializer = deserializer;
        this.handlers = handlers;
        this.transactionManager = transactionManager;
        this.offsetStore = offsetStore;
        this.retryPolicy = retryPolicy;
        this.circuitBreaker = circuitBreaker;
    }

    /**
     * Конструктор без resilience-обвязки — для тестов уровня ЛР 1-3,
     * где retry/CB не задействованы.
     */
    public EventDispatcher(EventDeserializer deserializer,
                           List<ProjectionHandler> handlers,
                           TransactionManager transactionManager,
                           OffsetStore offsetStore) {
        this(deserializer, handlers, transactionManager, offsetStore,
                RetryPolicy.noRetry(), CircuitBreakerFactory.disabled("test-no-op"));
    }

    public CircuitBreaker circuitBreaker() {
        return circuitBreaker;
    }

    /**
     * Обрабатывает одну запись из Kafka в транзакции (с retry + CB).
     *
     * @throws SQLException                  если БД недоступна и retry исчерпан
     * @throws CallNotPermittedException     если circuit breaker открыт
     */
    public DispatchResult dispatch(ConsumerRecord<String, String> record)
            throws SQLException, CallNotPermittedException {
        DomainEvent event;
        try {
            event = deserializer.deserialize(record.value());
        } catch (EventDeserializationException e) {
            log.error("Failed to deserialize event: partition={}, offset={}, error={}",
                    record.partition(), record.offset(), e.getMessage());
            advanceOffsetForPoisonPill(record);
            return DispatchResult.POISON_PILL_SKIPPED;
        }

        log.debug("Dispatching event: type={}, orderId={}, partition={}, offset={}",
                event.getClass().getSimpleName(), event.orderId(), record.partition(), record.offset());

        executeResilient(() -> applyEventInTransaction(event, record));

        log.debug("Event processed: type={}, orderId={}, partition={}, offset={}",
                event.getClass().getSimpleName(), event.orderId(), record.partition(), record.offset());
        return DispatchResult.PROCESSED;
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

    /**
     * Оборачивает работу с БД в retry + circuit breaker.
     * Распаковывает обёртки Exception до исходного SQLException/CallNotPermittedException.
     */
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
