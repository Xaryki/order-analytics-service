package com.eventprojection;

import com.eventprojection.config.AppConfig;
import com.eventprojection.consumer.ConsumerFactory;
import com.eventprojection.consumer.ConsumerLoop;
import com.eventprojection.db.DataSourceFactory;
import com.eventprojection.db.DatabaseInitializer;
import com.eventprojection.deserializer.JacksonEventDeserializer;
import com.eventprojection.dispatcher.EventDispatcher;
import com.eventprojection.handler.OrderProjectionHandler;
import com.eventprojection.handler.ProjectionHandler;
import com.eventprojection.handler.UserStatsHandler;
import com.eventprojection.offset.OffsetStore;
import com.eventprojection.offset.PostgresOffsetStore;
import com.eventprojection.transaction.TransactionManager;
import com.zaxxer.hikari.HikariDataSource;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

public class App {

    private static final Logger log = LoggerFactory.getLogger(App.class);

    public static void main(String[] args) {
        log.info("Starting Event Projection Service...");

        AppConfig config = AppConfig.fromEnv();
        log.info("Configuration loaded: kafka={}, db={}, httpPort={}",
                config.kafkaBootstrapServers(), config.dbUrl(), config.httpPort());

        HikariDataSource dataSource = DataSourceFactory.create(config);
        log.info("Connection pool created: maxSize={}", config.dbPoolSize());

        DatabaseInitializer dbInit = new DatabaseInitializer(dataSource);
        dbInit.initialize();

        // ЛР 3: OffsetStore и TransactionManager для exactly-once
        OffsetStore offsetStore = new PostgresOffsetStore(dataSource);
        TransactionManager transactionManager = new TransactionManager(dataSource);

        List<ProjectionHandler> handlers = List.of(
                new OrderProjectionHandler(),
                new UserStatsHandler()
        );

        EventDispatcher dispatcher = new EventDispatcher(
                new JacksonEventDeserializer(),
                handlers,
                transactionManager,
                offsetStore
        );

        KafkaConsumer<String, String> consumer = ConsumerFactory.create(config);
        ConsumerLoop consumerLoop = new ConsumerLoop(consumer, dispatcher, offsetStore, config.kafkaTopic());
        Thread consumerThread = new Thread(consumerLoop, "consumer-loop");
        consumerThread.start();

        log.info("Event Projection Service started. Kafka topic: {}, HTTP port: {}, exactly-once: enabled",
                config.kafkaTopic(), config.httpPort());

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutting down...");
            consumerLoop.shutdown();
            try {
                consumerThread.join(10_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            dataSource.close();
            log.info("Shutdown complete");
        }));

        try {
            consumerThread.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.info("Main thread interrupted, exiting");
        }
    }
}
