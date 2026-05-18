package com.eventprojection.consumer;

import com.eventprojection.degradation.DegradationController;
import com.eventprojection.degradation.DegradationMode;
import com.eventprojection.dispatcher.EventDispatcher;
import com.eventprojection.metrics.AppMetrics;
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
 * ЛР 3 — exactly-once, ЛР 4 — pause/resume по CB, ЛР 5 — virtual thread per partition,
 * ЛР 6 — метрики events.consumed + consumer.lag.<br>
 * ЛР 7 — деградация: при росте lag/нехватке пула DegradationController переключает
 * режим обработки:
 * <ul>
 *   <li>BATCH — partition обрабатывается через {@link EventDispatcher#dispatchBatch};</li>
 *   <li>PRIORITY_DROP / SAMPLING — диспатчер сам решает, какие события дропать.</li>
 * </ul>
 */
public class ConsumerLoop implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(ConsumerLoop.class);
    private static final long LAG_UPDATE_INTERVAL_MS = 5_000;
    private static final long DEGRADATION_EVAL_INTERVAL_MS = 2_000;

    private final KafkaConsumer<String, String> consumer;
    private final EventDispatcher dispatcher;
    private final OffsetStore offsetStore;
    private final CircuitBreaker circuitBreaker;
    private final AppMetrics metrics;
    private final DegradationController degradationController;
    private final String topic;
    private volatile boolean running = true;
    private boolean paused = false;
    private long lastLagUpdateMs = 0;
    private long lastDegradationEvalMs = 0;

    public ConsumerLoop(KafkaConsumer<String, String> consumer,
                        EventDispatcher dispatcher,
                        OffsetStore offsetStore,
                        String topic) {
        this(consumer, dispatcher, offsetStore, dispatcher.circuitBreaker(),
                dispatcher.metrics(), dispatcher.degradationController(), topic);
    }

    public ConsumerLoop(KafkaConsumer<String, String> consumer,
                        EventDispatcher dispatcher,
                        OffsetStore offsetStore,
                        CircuitBreaker circuitBreaker,
                        AppMetrics metrics,
                        String topic) {
        this(consumer, dispatcher, offsetStore, circuitBreaker, metrics,
                dispatcher.degradationController(), topic);
    }

    public ConsumerLoop(KafkaConsumer<String, String> consumer,
                        EventDispatcher dispatcher,
                        OffsetStore offsetStore,
                        CircuitBreaker circuitBreaker,
                        AppMetrics metrics,
                        DegradationController degradationController,
                        String topic) {
        this.consumer = consumer;
        this.dispatcher = dispatcher;
        this.offsetStore = offsetStore;
        this.circuitBreaker = circuitBreaker;
        this.metrics = metrics;
        this.degradationController = degradationController;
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
                maybeUpdateConsumerLag();
                maybeEvaluateDegradation();

                if (records.isEmpty()) {
                    continue;
                }

                metrics.eventsConsumed().increment(records.count());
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

    private void processBatch(ConsumerRecords<String, String> records) {
        Map<TopicPartition, List<ConsumerRecord<String, String>>> byPartition = groupByPartition(records);
        List<PartitionResult> results = new ArrayList<>(byPartition.size());
        DegradationMode mode = currentMode();

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<PartitionResult>> futures = new ArrayList<>(byPartition.size());
            for (var entry : byPartition.entrySet()) {
                TopicPartition tp = entry.getKey();
                List<ConsumerRecord<String, String>> partitionRecords = entry.getValue();
                futures.add(executor.submit(() -> processPartition(tp, partitionRecords, mode)));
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

    private PartitionResult processPartition(TopicPartition partition,
                                              List<ConsumerRecord<String, String>> records,
                                              DegradationMode mode) {
        if (mode == DegradationMode.BATCH && records.size() > 1) {
            return processPartitionAsBatch(partition, records);
        }
        return processPartitionPerRecord(partition, records);
    }

    private PartitionResult processPartitionPerRecord(TopicPartition partition,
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

    private PartitionResult processPartitionAsBatch(TopicPartition partition,
                                                    List<ConsumerRecord<String, String>> records) {
        try {
            dispatcher.dispatchBatch(records);
            return PartitionResult.success(partition);
        } catch (CallNotPermittedException | SQLException e) {
            log.warn("Failed to process batch (will retry from first offset): " +
                            "partition={}, firstOffset={}, size={}, error={}",
                    partition, records.get(0).offset(), records.size(), e.getMessage());
            return PartitionResult.failed(partition, records.get(0));
        } catch (Exception e) {
            log.error("Unexpected error processing batch: partition={}, size={}",
                    partition, records.size(), e);
            throw new RuntimeException("Partition " + partition + " batch failed unexpectedly", e);
        }
    }

    private void rewindToFailedRecord(ConsumerRecord<String, String> record) {
        TopicPartition tp = new TopicPartition(record.topic(), record.partition());
        try {
            consumer.seek(tp, record.offset());
        } catch (Exception seekError) {
            log.error("Failed to seek back to offset {} on partition {}: {}",
                    record.offset(), record.partition(), seekError.getMessage());
        }
    }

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

    private void maybeUpdateConsumerLag() {
        long now = System.currentTimeMillis();
        if (now - lastLagUpdateMs < LAG_UPDATE_INTERVAL_MS) {
            return;
        }
        lastLagUpdateMs = now;

        Set<TopicPartition> assigned = consumer.assignment();
        if (assigned.isEmpty()) {
            metrics.setConsumerLag(0);
            return;
        }
        try {
            Map<TopicPartition, Long> endOffsets = consumer.endOffsets(assigned, Duration.ofSeconds(2));
            long lag = 0;
            for (TopicPartition tp : assigned) {
                long current = consumer.position(tp, Duration.ofSeconds(2));
                long end = endOffsets.getOrDefault(tp, current);
                lag += Math.max(0, end - current);
            }
            metrics.setConsumerLag(lag);
        } catch (Exception e) {
            log.debug("Failed to compute consumer lag: {}", e.getMessage());
        }
    }

    private void maybeEvaluateDegradation() {
        if (degradationController == null) {
            return;
        }
        long now = System.currentTimeMillis();
        if (now - lastDegradationEvalMs < DEGRADATION_EVAL_INTERVAL_MS) {
            return;
        }
        lastDegradationEvalMs = now;
        try {
            degradationController.evaluate();
        } catch (Exception e) {
            log.debug("Degradation evaluation failed: {}", e.getMessage());
        }
    }

    private DegradationMode currentMode() {
        return degradationController == null ? DegradationMode.NORMAL : degradationController.currentMode();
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
