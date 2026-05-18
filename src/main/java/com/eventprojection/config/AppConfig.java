package com.eventprojection.config;

public record AppConfig(
        String kafkaBootstrapServers,
        String kafkaTopic,
        String kafkaGroupId,
        String dbUrl,
        String dbUser,
        String dbPassword,
        int dbPoolSize,
        int httpPort,
        int retryMaxAttempts,
        long retryInitialDelayMs,
        double retryMultiplier,
        long retryMaxDelayMs,
        float cbFailureRateThreshold,
        int cbSlidingWindowSize,
        int cbMinimumNumberOfCalls,
        long cbWaitDurationInOpenStateMs,
        int cbPermittedCallsInHalfOpenState,
        long degradationBatchLagThreshold,
        long degradationPriorityDropLagThreshold,
        long degradationSamplingLagThreshold,
        int degradationSamplingFactor
) {

    public static AppConfig fromEnv() {
        return new AppConfig(
                env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
                env("KAFKA_TOPIC", "domain-events"),
                env("KAFKA_GROUP_ID", "event-projection-service"),
                env("DB_URL", "jdbc:postgresql://localhost:5432/projections"),
                env("DB_USER", "postgres"),
                env("DB_PASSWORD", "postgres"),
                Integer.parseInt(env("DB_POOL_SIZE", "10")),
                Integer.parseInt(env("HTTP_PORT", "8080")),
                Integer.parseInt(env("RETRY_MAX_ATTEMPTS", "3")),
                Long.parseLong(env("RETRY_INITIAL_DELAY_MS", "200")),
                Double.parseDouble(env("RETRY_MULTIPLIER", "2.0")),
                Long.parseLong(env("RETRY_MAX_DELAY_MS", "5000")),
                Float.parseFloat(env("CB_FAILURE_RATE_THRESHOLD", "50")),
                Integer.parseInt(env("CB_SLIDING_WINDOW_SIZE", "10")),
                Integer.parseInt(env("CB_MINIMUM_CALLS", "5")),
                Long.parseLong(env("CB_WAIT_DURATION_OPEN_MS", "5000")),
                Integer.parseInt(env("CB_HALF_OPEN_CALLS", "2")),
                Long.parseLong(env("DEGRADATION_BATCH_LAG", "1000")),
                Long.parseLong(env("DEGRADATION_PRIORITY_DROP_LAG", "5000")),
                Long.parseLong(env("DEGRADATION_SAMPLING_LAG", "20000")),
                Integer.parseInt(env("DEGRADATION_SAMPLING_FACTOR", "5"))
        );
    }

    private static String env(String key, String defaultValue) {
        String value = System.getenv(key);
        return (value != null && !value.isBlank()) ? value : defaultValue;
    }
}
