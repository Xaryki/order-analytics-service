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
import com.eventprojection.http.HttpApiServer;
import com.eventprojection.metrics.AppMetrics;
import com.eventprojection.offset.OffsetStore;
import com.eventprojection.offset.PostgresOffsetStore;
import com.eventprojection.resilience.CircuitBreakerFactory;
import com.eventprojection.resilience.RetryPolicy;
import com.eventprojection.transaction.TransactionManager;
import com.zaxxer.hikari.HikariDataSource;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Duration;
import java.util.List;

public class App {

    private static final Logger log = LoggerFactory.getLogger(App.class);

    public static void main(String[] args) throws IOException {
        log.info("Starting Event Projection Service...");

        AppConfig config = AppConfig.fromEnv();
        log.info("Configuration loaded: kafka={}, db={}, httpPort={}",
                config.kafkaBootstrapServers(), config.dbUrl(), config.httpPort());

        HikariDataSource dataSource = DataSourceFactory.create(config);
        log.info("Connection pool created: maxSize={}", config.dbPoolSize());

        DatabaseInitializer dbInit = new DatabaseInitializer(dataSource);
        dbInit.initialize();

        OffsetStore offsetStore = new PostgresOffsetStore(dataSource);
        TransactionManager transactionManager = new TransactionManager(dataSource);

        RetryPolicy retryPolicy = new RetryPolicy(
                config.retryMaxAttempts(),
                config.retryInitialDelayMs(),
                config.retryMultiplier(),
                config.retryMaxDelayMs()
        );
        CircuitBreaker circuitBreaker = CircuitBreakerFactory.create(
                "db",
                config.cbFailureRateThreshold(),
                config.cbSlidingWindowSize(),
                config.cbMinimumNumberOfCalls(),
                Duration.ofMillis(config.cbWaitDurationInOpenStateMs()),
                config.cbPermittedCallsInHalfOpenState()
        );

        // ЛР 6: метрики Prometheus + биндинги к pool и circuit breaker
        AppMetrics metrics = new AppMetrics();
        metrics.bindDataSource(dataSource);
        metrics.bindCircuitBreaker(circuitBreaker);

        List<ProjectionHandler> handlers = List.of(
                new OrderProjectionHandler(),
                new UserStatsHandler()
        );

        EventDispatcher dispatcher = new EventDispatcher(
                new JacksonEventDeserializer(),
                handlers,
                transactionManager,
                offsetStore,
                retryPolicy,
                circuitBreaker,
                metrics
        );

        KafkaConsumer<String, String> consumer = ConsumerFactory.create(config);
        ConsumerLoop consumerLoop = new ConsumerLoop(consumer, dispatcher, offsetStore, config.kafkaTopic());
        Thread consumerThread = new Thread(consumerLoop, "consumer-loop");
        consumerThread.start();

        HttpApiServer httpServer = new HttpApiServer(config.httpPort(), dataSource, metrics);
        httpServer.start();

        log.info("Event Projection Service started. Kafka topic: {}, HTTP port: {}, " +
                        "exactly-once: enabled, retry={}x backoff={}ms, CB failureRate={}%, " +
                        "metrics: /metrics, health: /health",
                config.kafkaTopic(), config.httpPort(),
                config.retryMaxAttempts(), config.retryInitialDelayMs(), config.cbFailureRateThreshold());

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutting down...");
            httpServer.stop(5);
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
