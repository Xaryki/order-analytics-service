package com.eventprojection.config;

public record AppConfig(
        String kafkaBootstrapServers,
        String kafkaTopic,
        String kafkaGroupId,
        String dbUrl,
        String dbUser,
        String dbPassword,
        int dbPoolSize,
        int httpPort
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
                Integer.parseInt(env("HTTP_PORT", "8080"))
        );
    }

    private static String env(String key, String defaultValue) {
        String value = System.getenv(key);
        return (value != null && !value.isBlank()) ? value : defaultValue;
    }
}
