package com.eventprojection.resilience;

import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RetryPolicyTest {

    @Test
    void shouldReturnResultWithoutRetryOnSuccess() throws Exception {
        RetryPolicy retry = new RetryPolicy(3, 10, 2.0, 100);
        AtomicInteger calls = new AtomicInteger();

        String result = retry.execute(() -> {
            calls.incrementAndGet();
            return "ok";
        });

        assertThat(result).isEqualTo("ok");
        assertThat(calls.get()).isEqualTo(1);
    }

    @Test
    void shouldRetryOnSqlExceptionAndSucceedOnLastAttempt() throws Exception {
        RetryPolicy retry = new RetryPolicy(3, 5, 2.0, 50);
        AtomicInteger calls = new AtomicInteger();

        String result = retry.execute(() -> {
            int attempt = calls.incrementAndGet();
            if (attempt < 3) {
                throw new SQLException("temporary failure #" + attempt);
            }
            return "recovered";
        });

        assertThat(result).isEqualTo("recovered");
        assertThat(calls.get()).isEqualTo(3);
    }

    @Test
    void shouldFailAfterMaxAttempts() {
        RetryPolicy retry = new RetryPolicy(3, 5, 2.0, 50);
        AtomicInteger calls = new AtomicInteger();

        assertThatThrownBy(() -> retry.execute(() -> {
            calls.incrementAndGet();
            throw new SQLException("permanent failure");
        }))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("permanent failure");

        assertThat(calls.get()).isEqualTo(3);
    }

    @Test
    void shouldNotRetryNonRetriableException() {
        RetryPolicy retry = new RetryPolicy(5, 5, 2.0, 50);
        AtomicInteger calls = new AtomicInteger();

        assertThatThrownBy(() -> retry.execute(() -> {
            calls.incrementAndGet();
            throw new IllegalStateException("logic bug");
        }))
                .isInstanceOf(IllegalStateException.class);

        assertThat(calls.get()).isEqualTo(1);
    }

    @Test
    void shouldRetryRuntimeExceptionCausedBySqlException() throws Exception {
        RetryPolicy retry = new RetryPolicy(3, 5, 2.0, 50);
        AtomicInteger calls = new AtomicInteger();

        String result = retry.execute(() -> {
            int attempt = calls.incrementAndGet();
            if (attempt < 2) {
                throw new RuntimeException("wrapped", new SQLException("db down"));
            }
            return "ok";
        });

        assertThat(result).isEqualTo("ok");
        assertThat(calls.get()).isEqualTo(2);
    }

    @Test
    void shouldApplyExponentialBackoff() throws Exception {
        RetryPolicy retry = new RetryPolicy(3, 50, 3.0, 1000);
        AtomicInteger calls = new AtomicInteger();
        long start = System.currentTimeMillis();

        assertThatThrownBy(() -> retry.execute(() -> {
            calls.incrementAndGet();
            throw new SQLException("fail");
        })).isInstanceOf(SQLException.class);

        long elapsed = System.currentTimeMillis() - start;
        // attempt 1 -> sleep 50ms -> attempt 2 -> sleep 150ms -> attempt 3 -> fail
        // ожидаем минимум 50 + 150 = 200 ms, минус погрешность
        assertThat(elapsed).isGreaterThanOrEqualTo(180);
        assertThat(calls.get()).isEqualTo(3);
    }

    @Test
    void shouldCapDelayAtMaxDelay() throws Exception {
        RetryPolicy retry = new RetryPolicy(4, 100, 10.0, 150);
        AtomicInteger calls = new AtomicInteger();
        long start = System.currentTimeMillis();

        assertThatThrownBy(() -> retry.execute(() -> {
            calls.incrementAndGet();
            throw new SQLException("fail");
        })).isInstanceOf(SQLException.class);

        long elapsed = System.currentTimeMillis() - start;
        // sleeps: 100ms, 150ms (capped), 150ms (capped) -> 400ms total
        // верхняя оценка: 100 + 150 + 150 + накладные расходы
        assertThat(elapsed).isLessThan(900);
        assertThat(calls.get()).isEqualTo(4);
    }

    @Test
    void noRetryShouldExecuteExactlyOnce() {
        RetryPolicy retry = RetryPolicy.noRetry();
        AtomicInteger calls = new AtomicInteger();

        assertThatThrownBy(() -> retry.execute(() -> {
            calls.incrementAndGet();
            throw new SQLException("fail");
        })).isInstanceOf(SQLException.class);

        assertThat(calls.get()).isEqualTo(1);
        assertThat(retry.maxAttempts()).isEqualTo(1);
    }

    @Test
    void rejectInvalidConfiguration() {
        assertThatThrownBy(() -> new RetryPolicy(0, 10, 2.0, 100))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RetryPolicy(3, -1, 2.0, 100))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RetryPolicy(3, 10, 0.5, 100))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
