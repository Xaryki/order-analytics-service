package com.eventprojection.resilience;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

/**
 * Фабрика {@link CircuitBreaker} для защиты от длительных сбоев PostgreSQL.
 * <p>
 * При срабатывании circuit breaker открывается и блокирует вызовы к БД на
 * {@code waitDurationInOpenState}. По истечении этого времени переходит в
 * HALF_OPEN и пропускает несколько пробных вызовов: при успехе закрывается,
 * при сбое снова открывается.
 */
public final class CircuitBreakerFactory {

    private static final Logger log = LoggerFactory.getLogger(CircuitBreakerFactory.class);

    private CircuitBreakerFactory() {
    }

    public static CircuitBreaker create(String name,
                                        float failureRateThreshold,
                                        int slidingWindowSize,
                                        int minimumNumberOfCalls,
                                        Duration waitDurationInOpenState,
                                        int permittedCallsInHalfOpenState) {
        CircuitBreakerConfig config = CircuitBreakerConfig.custom()
                .failureRateThreshold(failureRateThreshold)
                .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
                .slidingWindowSize(slidingWindowSize)
                .minimumNumberOfCalls(minimumNumberOfCalls)
                .waitDurationInOpenState(waitDurationInOpenState)
                .permittedNumberOfCallsInHalfOpenState(permittedCallsInHalfOpenState)
                .automaticTransitionFromOpenToHalfOpenEnabled(true)
                .build();

        CircuitBreaker cb = CircuitBreaker.of(name, config);
        attachLogging(cb);
        return cb;
    }

    /**
     * Circuit breaker, который никогда не открывается — для тестов, в которых
     * нужно гарантированно пропускать все вызовы.
     */
    public static CircuitBreaker disabled(String name) {
        CircuitBreakerConfig config = CircuitBreakerConfig.custom()
                .failureRateThreshold(100.0f)
                .slidingWindowSize(1_000_000)
                .minimumNumberOfCalls(1_000_000)
                .waitDurationInOpenState(Duration.ofMillis(1))
                .build();
        return CircuitBreaker.of(name, config);
    }

    private static void attachLogging(CircuitBreaker cb) {
        cb.getEventPublisher()
                .onStateTransition(event -> log.warn(
                        "Circuit breaker [{}] state: {} -> {}",
                        cb.getName(),
                        event.getStateTransition().getFromState(),
                        event.getStateTransition().getToState()))
                .onError(event -> log.debug(
                        "Circuit breaker [{}] recorded error: {}",
                        cb.getName(), event.getThrowable().toString()))
                .onCallNotPermitted(event -> log.warn(
                        "Circuit breaker [{}] is OPEN — call not permitted",
                        cb.getName()));
    }
}
