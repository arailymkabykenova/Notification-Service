package kz.highload.notification.delivery;

import java.time.Duration;
import java.util.random.RandomGenerator;
import kz.highload.notification.resilience.TransientFailureException;

/**
 * Mock provider (the task allows mocking): waits {@code latency}, then fails with
 * probability {@code failureRate} the way a real provider answers 503.
 */
public final class SimulatedProvider implements ChannelProvider {

    private final Duration latency;
    private final double failureRate;
    private final RandomGenerator random;

    public SimulatedProvider(Duration latency, double failureRate, RandomGenerator random) {
        this.latency = latency;
        this.failureRate = failureRate;
        this.random = random;
    }

    @Override
    public void send(DeliveryMessage message) {
        if (!latency.isZero()) {
            sleep(latency);
        }
        if (random.nextDouble() < failureRate) {
            throw new TransientFailureException("provider answered 503 for " + message.notificationId());
        }
    }

    private static void sleep(Duration duration) {
        try {
            Thread.sleep(duration);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new TransientFailureException("provider call interrupted", interrupted);
        }
    }
}
