package kz.highload.notification;

import java.time.Duration;
import kz.highload.notification.delivery.DeliveryConfig;

public record NodeConfig(
        int restPort,
        int grpcPort,
        int queueCapacity,
        Duration idempotencyTtl,
        Duration providerLatency,
        double providerFailureRate,
        boolean deliveryEnabled,
        DeliveryConfig delivery) {

    public static NodeConfig defaults() {
        return new NodeConfig(8080, 9090, 1_000_000, Duration.ofHours(24),
                Duration.ofMillis(100), 0.05, true, DeliveryConfig.production());
    }

    /** Ephemeral ports, no sending: the benchmark measures the API protocol, not the providers. */
    public static NodeConfig forBenchmark() {
        return new NodeConfig(0, 0, 1_000_000, Duration.ofHours(24),
                Duration.ZERO, 0.0, false, DeliveryConfig.production());
    }
}
