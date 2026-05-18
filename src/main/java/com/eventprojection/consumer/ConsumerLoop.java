package com.eventprojection.consumer;

import com.eventprojection.dispatcher.EventDispatcher;
import com.eventprojection.offset.OffsetStore;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Главный цикл потребления событий из Kafka.
 * <p>
 * В ЛР 3 добавлена поддержка exactly-once:
 * - Подписка с ConsumerRebalanceListener (seek на offset из PostgreSQL при rebalance)
 * - Нет auto-commit: offset сохраняется в БД внутри транзакции через EventDispatcher
 * - При рестарте обработка продолжается с последнего зафиксированного offset'а
 */
public class ConsumerLoop implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(ConsumerLoop.class);

    private final KafkaConsumer<String, String> consumer;
    private final EventDispatcher dispatcher;
    private final OffsetStore offsetStore;
    private final String topic;
    private volatile boolean running = true;

    public ConsumerLoop(KafkaConsumer<String, String> consumer,
                        EventDispatcher dispatcher,
                        OffsetStore offsetStore,
                        String topic) {
        this.consumer = consumer;
        this.dispatcher = dispatcher;
        this.offsetStore = offsetStore;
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
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                if (records.isEmpty()) {
                    continue;
                }

                Map<TopicPartition, List<ConsumerRecord<String, String>>> byPartition = groupByPartition(records);

                for (var entry : byPartition.entrySet()) {
                    TopicPartition partition = entry.getKey();
                    List<ConsumerRecord<String, String>> partitionRecords = entry.getValue();

                    for (ConsumerRecord<String, String> record : partitionRecords) {
                        try {
                            dispatcher.dispatch(record);
                        } catch (Exception e) {
                            log.error("Failed to process record: topic={}, partition={}, offset={}, error={}",
                                    record.topic(), record.partition(), record.offset(), e.getMessage(), e);
                            throw new RuntimeException("Stopping consumer loop after processing failure", e);
                        }
                    }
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
