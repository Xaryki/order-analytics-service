package com.eventprojection.consumer;

import com.eventprojection.dispatcher.EventDispatcher;
import com.eventprojection.offset.OffsetStore;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Главный цикл потребления событий из Kafka.
 * <p>
 * ЛР 3: exactly-once — подписка с {@link OffsetSeekingRebalanceListener},
 * offset сохраняется в БД внутри транзакции.
 * <p>
 * ЛР 4: устойчивость к сбоям PostgreSQL —
 * <ul>
 *   <li>при открытии circuit breaker'а consumer ставится на паузу
 *       (poll() продолжает работать, но записи не возвращаются);</li>
 *   <li>при закрытии CB consumer возобновляет обработку;</li>
 *   <li>при сбое транзакции offset партиции откатывается на провалившуюся
 *       запись (seek), чтобы при следующем poll() её обработать заново.
 *       Так события не теряются за время недоступности БД.</li>
 * </ul>
 */
public class ConsumerLoop implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(ConsumerLoop.class);

    private final KafkaConsumer<String, String> consumer;
    private final EventDispatcher dispatcher;
    private final OffsetStore offsetStore;
    private final CircuitBreaker circuitBreaker;
    private final String topic;
    private volatile boolean running = true;
    private boolean paused = false;

    public ConsumerLoop(KafkaConsumer<String, String> consumer,
                        EventDispatcher dispatcher,
                        OffsetStore offsetStore,
                        String topic) {
        this(consumer, dispatcher, offsetStore, dispatcher.circuitBreaker(), topic);
    }

    public ConsumerLoop(KafkaConsumer<String, String> consumer,
                        EventDispatcher dispatcher,
                        OffsetStore offsetStore,
                        CircuitBreaker circuitBreaker,
                        String topic) {
        this.consumer = consumer;
        this.dispatcher = dispatcher;
        this.offsetStore = offsetStore;
        this.circuitBreaker = circuitBreaker;
        this.topic = topic;
    }

    @Override
    public void run() {
        log.info("Consumer loop started, topic={}", topic);
        try {
            consumer.subscribe(
                    List.of(topic),
                    new OffsetSeekingRebalanceListener(consumer, offsetStore)
            );

            while (running) {
                syncPauseStateWithCircuitBreaker();

                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                if (records.isEmpty()) {
                    continue;
                }

                if (!processBatch(records)) {
                    // Сбой БД — выходим из обработки batch'а, ждём восстановления
                    continue;
                }
            }
        } catch (org.apache.kafka.common.errors.WakeupException e) {
            if (running) {
                throw e;
            }
            log.info("Consumer wakeup received, shutting down");
        } finally {
            consumer.close();
            log.info("Consumer closed");
        }
    }

    public void shutdown() {
        log.info("Consumer loop shutdown requested");
        running = false;
        consumer.wakeup();
    }

    /**
     * Обрабатывает batch записей. Возвращает {@code true} если все записи
     * обработаны успешно, {@code false} если был сбой БД и обработка
     * прервана (offset откачен, следующий poll получит запись заново).
     */
    private boolean processBatch(ConsumerRecords<String, String> records) {
        Map<TopicPartition, List<ConsumerRecord<String, String>>> byPartition = groupByPartition(records);

        for (var entry : byPartition.entrySet()) {
            for (ConsumerRecord<String, String> record : entry.getValue()) {
                try {
                    dispatcher.dispatch(record);
                } catch (CallNotPermittedException | SQLException e) {
                    log.warn("Failed to process record (will retry after recovery): " +
                                    "partition={}, offset={}, error={}",
                            record.partition(), record.offset(), e.getMessage());
                    rewindToFailedRecord(record);
                    return false;
                } catch (Exception e) {
                    log.error("Unexpected error processing record: partition={}, offset={}",
                            record.partition(), record.offset(), e);
                    throw new RuntimeException("Stopping consumer loop after unexpected failure", e);
                }
            }
        }
        return true;
    }

    /**
     * Откатывает offset партиции на провалившуюся запись, чтобы при
     * следующем poll() её получить и обработать заново.
     */
    private void rewindToFailedRecord(ConsumerRecord<String, String> record) {
        TopicPartition tp = new TopicPartition(record.topic(), record.partition());
        try {
            consumer.seek(tp, record.offset());
        } catch (Exception seekError) {
            log.error("Failed to seek back to offset {} on partition {}: {}",
                    record.offset(), record.partition(), seekError.getMessage());
        }
    }

    /**
     * Подстраивает pause/resume под состояние circuit breaker'а.
     * При OPEN — pause всех назначенных партиций, при CLOSED/HALF_OPEN — resume.
     */
    private void syncPauseStateWithCircuitBreaker() {
        boolean cbOpen = circuitBreaker.getState() == CircuitBreaker.State.OPEN;
        Set<TopicPartition> assigned = consumer.assignment();

        if (cbOpen && !paused) {
            if (!assigned.isEmpty()) {
                consumer.pause(assigned);
                paused = true;
                log.warn("Consumer paused: circuit breaker is OPEN");
            }
        } else if (!cbOpen && paused) {
            consumer.resume(assigned);
            paused = false;
            log.info("Consumer resumed: circuit breaker is {}", circuitBreaker.getState());
        }
    }

    private Map<TopicPartition, List<ConsumerRecord<String, String>>> groupByPartition(
            ConsumerRecords<String, String> records) {
        Map<TopicPartition, List<ConsumerRecord<String, String>>> grouped = new HashMap<>();
        for (ConsumerRecord<String, String> record : records) {
            TopicPartition tp = new TopicPartition(record.topic(), record.partition());
            grouped.computeIfAbsent(tp, k -> new ArrayList<>()).add(record);
        }
        return grouped;
    }
}
