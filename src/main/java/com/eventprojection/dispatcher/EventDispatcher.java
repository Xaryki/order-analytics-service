package com.eventprojection.dispatcher;

import com.eventprojection.deserializer.EventDeserializationException;
import com.eventprojection.deserializer.EventDeserializer;
import com.eventprojection.event.DomainEvent;
import com.eventprojection.handler.ProjectionHandler;
import com.eventprojection.offset.OffsetStore;
import com.eventprojection.transaction.TransactionManager;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

/**
 * Диспетчер событий: десериализация, маршрутизация по handler'ам, транзакционная запись.
 * <p>
 * В ЛР 3 добавлена транзакционная обработка:
 * каждое событие обрабатывается внутри одной SQL-транзакции,
 * которая включает обновление проекции и сохранение offset'а.
 * Это обеспечивает exactly-once семантику.
 */
public class EventDispatcher {

    private static final Logger log = LoggerFactory.getLogger(EventDispatcher.class);

    private final EventDeserializer deserializer;
    private final List<ProjectionHandler> handlers;
    private final TransactionManager transactionManager;
    private final OffsetStore offsetStore;

    public enum DispatchResult {
        PROCESSED,
        POISON_PILL_SKIPPED
    }

    public EventDispatcher(EventDeserializer deserializer,
                           List<ProjectionHandler> handlers,
                           TransactionManager transactionManager,
                           OffsetStore offsetStore) {
        this.deserializer = deserializer;
        this.handlers = handlers;
        this.transactionManager = transactionManager;
        this.offsetStore = offsetStore;
    }

    /**
     * Обрабатывает одну запись из Kafka:
     * 1. Десериализация JSON → DomainEvent
     * 2. BEGIN транзакция
     * 3. Вызов всех подходящих handler'ов
     * 4. Сохранение offset'а (offset + 1, т.к. хранится следующий offset для seek)
     * 5. COMMIT
     * <p>
     * При ошибке десериализации запись пропускается (poison pill).
     * При ошибке БД транзакция откатывается, событие будет обработано повторно.
     */
    public DispatchResult dispatch(ConsumerRecord<String, String> record) {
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

        try {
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
                // Сохраняем offset + 1: при seek мы продолжим с СЛЕДУЮЩЕГО события
                offsetStore.saveOffset(
                        record.topic(),
                        record.partition(),
                        record.offset() + 1,
                        connection
                );
            });
        } catch (Exception e) {
            log.error("Transaction failed for event: orderId={}, type={}, partition={}, offset={}, error={}",
                    event.orderId(), event.getClass().getSimpleName(),
                    record.partition(), record.offset(), e.getMessage(), e);
            throw new RuntimeException("Failed to process event in transaction", e);
        }

        log.debug("Event processed: type={}, orderId={}, partition={}, offset={}",
                event.getClass().getSimpleName(), event.orderId(), record.partition(), record.offset());
        return DispatchResult.PROCESSED;
    }

    private void advanceOffsetForPoisonPill(ConsumerRecord<String, String> record) {
        try {
            transactionManager.executeInTransaction(connection ->
                    offsetStore.saveOffset(record.topic(), record.partition(), record.offset() + 1, connection)
            );
        } catch (Exception e) {
            throw new RuntimeException("Failed to advance offset for poison pill", e);
        }
    }
}
