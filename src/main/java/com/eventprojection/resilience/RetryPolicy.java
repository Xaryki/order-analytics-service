package com.eventprojection.resilience;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.util.concurrent.Callable;

/**
 * Retry с exponential backoff для временных сбоев PostgreSQL.
 * <p>
 * Ретраит только {@link SQLException} и RuntimeException, причиной которых
 * является SQLException. Все остальные исключения пробрасываются сразу
 * (CallNotPermittedException, NullPointerException и т.п.).
 */
public class RetryPolicy {

    private static final Logger log = LoggerFactory.getLogger(RetryPolicy.class);

    private final int maxAttempts;
    private final long initialDelayMs;
    private final double multiplier;
    private final long maxDelayMs;

    public RetryPolicy(int maxAttempts, long initialDelayMs, double multiplier, long maxDelayMs) {
        if (maxAttempts < 1) {
            throw new IllegalArgumentException("maxAttempts must be >= 1");
        }
        if (initialDelayMs < 0 || maxDelayMs < 0) {
            throw new IllegalArgumentException("delays must be >= 0");
        }
        if (multiplier < 1.0) {
            throw new IllegalArgumentException("multiplier must be >= 1.0");
        }
        this.maxAttempts = maxAttempts;
        this.initialDelayMs = initialDelayMs;
        this.multiplier = multiplier;
        this.maxDelayMs = maxDelayMs;
    }

    /**
     * Политика без ретраев — для тестов и для случаев, когда retry не требуется.
     */
    public static RetryPolicy noRetry() {
        return new RetryPolicy(1, 0, 1.0, 0);
    }

    public int maxAttempts() {
        return maxAttempts;
    }

    public <T> T execute(Callable<T> action) throws Exception {
        Exception lastError = null;
        long delay = initialDelayMs;
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                return action.call();
            } catch (Exception e) {
                if (!isRetriable(e)) {
                    throw e;
                }
                lastError = e;
                if (attempt < maxAttempts) {
                    log.warn("Attempt {}/{} failed: {}. Retrying in {} ms",
                            attempt, maxAttempts, e.getMessage(), delay);
                    try {
                        Thread.sleep(delay);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        throw ie;
                    }
                    delay = nextDelay(delay);
                } else {
                    log.warn("All {} attempts failed: {}", maxAttempts, e.getMessage());
                }
            }
        }
        throw lastError;
    }

    public void executeRunnable(CheckedRunnable runnable) throws Exception {
        execute(() -> {
            runnable.run();
            return null;
        });
    }

    private long nextDelay(long current) {
        long next = (long) (current * multiplier);
        return Math.min(next, maxDelayMs);
    }

    private boolean isRetriable(Throwable e) {
        Throwable cur = e;
        while (cur != null) {
            if (cur instanceof SQLException) {
                return true;
            }
            cur = cur.getCause();
        }
        return false;
    }

    @FunctionalInterface
    public interface CheckedRunnable {
        void run() throws Exception;
    }
}
