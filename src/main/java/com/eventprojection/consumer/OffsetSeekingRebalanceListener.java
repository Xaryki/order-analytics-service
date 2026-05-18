package com.eventprojection.consumer;

import com.eventprojection.offset.OffsetStore;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collection;

/**
 * ConsumerRebalanceListener, который при назначении партиций
 * читает сохранённые offset'ы из PostgreSQL и выполняет consumer.seek().
 * <p>
 * Это обеспечивает корректное продолжение обработки после рестарта или rebalance:
 * offset берётся из БД (где он зафиксирован вместе с данными), а не из Kafka __consumer_offsets.
 */
public class OffsetSeekingRebalanceListener implements ConsumerRebalanceListener {

    private static final Logger log = LoggerFactory.getLogger(OffsetSeekingRebalanceListener.class);

    private final KafkaConsumer<String, String> consumer;
    private final OffsetStore offsetStore;

    public OffsetSeekingRebalanceListener(KafkaConsumer<String, String> consumer, OffsetStore offsetStore) {
        this.consumer = consumer;
        this.offsetStore = offsetStore;
    }

    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        log.info("Partitions revoked: {}", partitions);
        // Ничего не делаем: offset'ы уже зафиксированы в БД вместе с данными
    }

    @Override
    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
        log.info("Partitions assigned: {}", partitions);
        for (TopicPartition tp : partitions) {
            long storedOffset = offsetStore.getOffset(tp.topic(), tp.partition());
            if (storedOffset >= 0) {
                consumer.seek(tp, storedOffset);
                log.info("Seeked to stored offset: topic={}, partition={}, offset={}",
                        tp.topic(), tp.partition(), storedOffset);
            } else {
                log.info("No stored offset for topic={}, partition={}, using auto.offset.reset policy",
                        tp.topic(), tp.partition());
            }
        }
    }
}
