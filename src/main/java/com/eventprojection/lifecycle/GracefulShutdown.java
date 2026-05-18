package com.eventprojection.lifecycle;

import com.eventprojection.consumer.ConsumerLoop;
import com.eventprojection.http.HttpApiServer;
import com.zaxxer.hikari.HikariDataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

/**
 * Координатор graceful shutdown.
 * <p>
 * Последовательность остановки:
 * <ol>
 *   <li>Останов consumer loop — {@code running=false} + {@code consumer.wakeup()}.
 *       Текущая итерация (включая partition workers в virtual thread'ах) доходит
 *       до конца. Таймаут — {@code consumerJoinTimeout}.</li>
 *   <li>Если consumer thread всё ещё жив — interrupt, дополнительные 5 сек.
 *       (interrupt прервёт SQL операцию через JDBC, транзакция откатится —
 *       offset не зафиксируется, при рестарте событие обработается заново —
 *       это совместимо с exactly-once).</li>
 *   <li>Останов HTTP API: новые запросы отклоняются, текущим даётся
 *       {@code httpStopSeconds} на завершение.</li>
 *   <li>Закрытие пула соединений (HikariCP).</li>
 * </ol>
 * Метод {@link #shutdown()} идемпотентен.
 */
public class GracefulShutdown {

    private static final Logger log = LoggerFactory.getLogger(GracefulShutdown.class);

    private final ConsumerLoop consumerLoop;
    private final Thread consumerThread;
    private final HttpApiServer httpServer;
    private final HikariDataSource dataSource;
    private final Duration consumerJoinTimeout;
    private final int httpStopSeconds;
    private volatile boolean shutdownStarted = false;

    public GracefulShutdown(ConsumerLoop consumerLoop,
                            Thread consumerThread,
                            HttpApiServer httpServer,
                            HikariDataSource dataSource) {
        this(consumerLoop, consumerThread, httpServer, dataSource,
                Duration.ofSeconds(30), 10);
    }

    public GracefulShutdown(ConsumerLoop consumerLoop,
                            Thread consumerThread,
                            HttpApiServer httpServer,
                            HikariDataSource dataSource,
                            Duration consumerJoinTimeout,
                            int httpStopSeconds) {
        this.consumerLoop = consumerLoop;
        this.consumerThread = consumerThread;
        this.httpServer = httpServer;
        this.dataSource = dataSource;
        this.consumerJoinTimeout = consumerJoinTimeout;
        this.httpStopSeconds = httpStopSeconds;
    }

    public synchronized void shutdown() {
        if (shutdownStarted) {
            log.debug("Graceful shutdown already in progress / completed");
            return;
        }
        shutdownStarted = true;
        log.info("Graceful shutdown started");

        stopConsumer();
        stopHttpServer();
        closeDataSource();

        log.info("Graceful shutdown complete");
    }

    private void stopConsumer() {
        if (consumerLoop == null || consumerThread == null) {
            return;
        }
        log.info("Stopping consumer loop (timeout {}s)...", consumerJoinTimeout.toSeconds());
        consumerLoop.shutdown();
        try {
            consumerThread.join(consumerJoinTimeout.toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted while waiting for consumer thread");
        }
        if (consumerThread.isAlive()) {
            log.warn("Consumer thread didn't stop in {}s, interrupting", consumerJoinTimeout.toSeconds());
            consumerThread.interrupt();
            try {
                consumerThread.join(5_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        log.info("Consumer loop stopped");
    }

    private void stopHttpServer() {
        if (httpServer == null) {
            return;
        }
        try {
            httpServer.stop(httpStopSeconds);
        } catch (Exception e) {
            log.warn("Failed to stop HTTP server cleanly: {}", e.getMessage());
        }
    }

    private void closeDataSource() {
        if (dataSource == null) {
            return;
        }
        try {
            dataSource.close();
            log.info("DataSource closed");
        } catch (Exception e) {
            log.warn("Failed to close DataSource cleanly: {}", e.getMessage());
        }
    }
}
