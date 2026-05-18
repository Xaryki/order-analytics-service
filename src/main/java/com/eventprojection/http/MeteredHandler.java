package com.eventprojection.http;

import com.eventprojection.metrics.AppMetrics;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.micrometer.core.instrument.Timer;

import java.io.IOException;

/**
 * Декоратор {@link HttpHandler}, который измеряет латентность каждого запроса
 * и складывает её в Timer {@code http.requests}.
 */
public class MeteredHandler implements HttpHandler {

    private final HttpHandler delegate;
    private final AppMetrics metrics;

    public MeteredHandler(HttpHandler delegate, AppMetrics metrics) {
        this.delegate = delegate;
        this.metrics = metrics;
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        Timer.Sample sample = Timer.start(metrics.meterRegistry());
        try {
            delegate.handle(exchange);
        } finally {
            sample.stop(metrics.httpRequests());
        }
    }
}
