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
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/**
 * Главный цикл потребления событий из Kafka.
 * <p>
 * ЛР 3: exactly-once — подписка с {@link OffsetSeekingRebalanceListener},
 * offset сохраняется в БД внутри транзакции.
 * <p>
 * ЛР 4: устойчивость к сбоям PostgreSQL — pause/resume по состоянию
 * circuit breaker'а, seek на провалившийся offset.
 * <p>
 * ЛР 5: конкурентность — записи распределяются по партициям, для каждой
 * партиции запускается отдельный <b>virtual thread</b>. Внутри партиции
 * порядок сохраняется (так требуется для корректности проекций), но
 * партиции обрабатываются параллельно. Сам {@link KafkaConsumer} остаётся
 * в одном потоке (он не thread-safe): poll(), pause(), seek() и subscribe()
 * вызываются только из главного потока.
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

                processBatch(records);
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
     * Распределяет записи по партициям и параллельно обрабатывает каждую
     * партицию в virtual thread. После завершения всех — выполняет seek
     * для партиций, где обработка сорвалась (rewind на failed offset).
     */
    private void processBatch(ConsumerRecords<String, String> records) {
        Map<TopicPartition, List<ConsumerRecord<String, String>>> byPartition = groupByPartition(records);
        List<PartitionResult> results = new ArrayList<>(byPartition.size());

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<PartitionResult>> futures = new ArrayList<>(byPartition.size());
            for (var entry : byPartition.entrySet()) {
                TopicPartition tp = entry.getKey();
                List<ConsumerRecord<String, String>> partitionRecords = entry.getValue();
                futures.add(executor.submit(() -> processPartition(tp, partitionRecords)));
            }
            for (Future<PartitionResult> future : futures) {
                try {
                    results.add(future.get());
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException("Interrupted while waiting for partition workers", ie);
                } catch (ExecutionException ee) {
                    Throwable cause = ee.getCause();
                    if (cause instanceof RuntimeException re) {
                        throw re;
                    }
                    throw new RuntimeException("Partition worker failed", cause);
                }
            }
        }

        for (PartitionResult r : results) {
            if (r.isFailed()) {
                rewindToFailedRecord(r.failedRecord());
            }
        }
    }

    /**
     * Обрабатывает все записи одной партиции последовательно. Останавливается
     * на первой неудачной записи и возвращает её, чтобы основной поток
     * откатил offset.
     */
    private PartitionResult processPartition(TopicPartition partition,
                                              List<ConsumerRecord<String, String>> records) {
        for (ConsumerRecord<String, String> record : records) {
            try {
                dispatcher.dispatch(record);
            } catch (CallNotPermittedException | SQLException e) {
                log.warn("Failed to process record (will retry after recovery): " +
                                "partition={}, offset={}, error={}",
                        record.partition(), record.offset(), e.getMessage());
                return PartitionResult.failed(partition, record);
            } catch (Exception e) {
                log.error("Unexpected error processing record: partition={}, offset={}",
                        record.partition(), record.offset(), e);
                throw new RuntimeException("Partition " + partition + " failed unexpectedly", e);
            }
        }
        return PartitionResult.success(partition);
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

    private record PartitionResult(TopicPartition partition, ConsumerRecord<String, String> failedRecord) {
        static PartitionResult success(TopicPartition p) {
            return new PartitionResult(p, null);
        }
        static PartitionResult failed(TopicPartition p, ConsumerRecord<String, String> r) {
            return new PartitionResult(p, r);
        }
        boolean isFailed() {
            return failedRecord != null;
        }
    }
}
