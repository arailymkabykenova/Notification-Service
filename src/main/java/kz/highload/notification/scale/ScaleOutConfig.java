package kz.highload.notification.scale;

import java.time.Duration;
import java.util.Map;

/**
 * SIS #4 settings, read from environment variables (in Kubernetes they come from the ConfigMap / Secret,
 * k8s/10-config.yaml), so the same container image runs as API or worker and every experiment is a
 * configuration change, not a code change.
 */
public record ScaleOutConfig(
        String mode,                 // APP_MODE: api | worker
        int restPort,                // 8080, API only
        int opsPort,                 // 8081, health + metrics, every pod
        String dbPrimaryUrl,
        String dbReplicaUrl,
        String dbUser,
        String dbPassword,
        int dbPoolSize,
        boolean readsOnReplica,
        String redisHost,
        int redisPort,
        boolean cacheEnabled,
        int cacheTtlSeconds,
        String kafkaBootstrap,
        String kafkaTopic,
        Duration kafkaSendTimeout,
        Duration idempotencyTtl,
        Duration providerLatency,
        double providerFailureRate,
        int drainSeconds) {

    public static ScaleOutConfig fromEnvironment() {
        return fromMap(System.getenv());
    }

    static ScaleOutConfig fromMap(Map<String, String> env) {
        return new ScaleOutConfig(
                get(env, "APP_MODE", "api"),
                Integer.parseInt(get(env, "REST_PORT", "8080")),
                Integer.parseInt(get(env, "OPS_PORT", "8081")),
                get(env, "DB_PRIMARY_URL", "jdbc:postgresql://localhost:5432/notifications"),
                get(env, "DB_REPLICA_URL", "jdbc:postgresql://localhost:5433/notifications"),
                get(env, "DB_USER", "app"),
                get(env, "DB_PASSWORD", "app"),
                Integer.parseInt(get(env, "DB_POOL_SIZE", "10")),
                Boolean.parseBoolean(get(env, "DB_READS_ON_REPLICA", "true")),
                get(env, "REDIS_HOST", "localhost"),
                Integer.parseInt(get(env, "REDIS_PORT", "6379")),
                Boolean.parseBoolean(get(env, "CACHE_ENABLED", "true")),
                Integer.parseInt(get(env, "CACHE_TTL_SECONDS", "300")),
                get(env, "KAFKA_BOOTSTRAP", "localhost:9092"),
                get(env, "KAFKA_TOPIC", "notifications"),
                Duration.ofMillis(Long.parseLong(get(env, "KAFKA_SEND_TIMEOUT_MS", "2000"))),
                Duration.ofHours(Long.parseLong(get(env, "IDEMPOTENCY_TTL_HOURS", "24"))),
                Duration.ofMillis(Long.parseLong(get(env, "PROVIDER_LATENCY_MS", "50"))),
                Double.parseDouble(get(env, "PROVIDER_FAILURE_RATE", "0.02")),
                Integer.parseInt(get(env, "DRAIN_SECONDS", "5")));
    }

    private static String get(Map<String, String> env, String name, String fallback) {
        String value = env.get(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
