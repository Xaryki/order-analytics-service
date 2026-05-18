package com.eventprojection.consumer;

import com.eventprojection.config.AppConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.util.Properties;

/**
 * Фабрика Kafka consumer'а.
 * <p>
 * В ЛР 3 отключён auto-commit (enable.auto.commit = false):
 * offset'ы теперь сохраняются в PostgreSQL вместе с данными
 * внутри одной SQL-транзакции (exactly-once семантика).
 * <p>
 * Подписка на топик выполняется не здесь, а в ConsumerLoop,
 * где передаётся ConsumerRebalanceListener для seek на offset из БД.
 */
public class ConsumerFactory {

    public static KafkaConsumer<String, String> create(AppConfig config) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.kafkaBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, config.kafkaGroupId());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "500");

        return new KafkaConsumer<>(props);
    }
}
