package kz.highload.notification.delivery;

import java.time.Duration;
import kz.highload.notification.resilience.RetryPolicy;

/**
 * Settings of the sending side.
 *
 * @param providerTimeout       per-attempt timeout of a provider call (SIS #1: 2 s)
 * @param retryPolicy           SIS #1: 5 attempts, backoff 1-2-4-8-16 s + jitter
 * @param maxInFlightPerChannel bulkhead size = semaphore permits per channel
 */
public record DeliveryConfig(
        Duration providerTimeout,
        RetryPolicy retryPolicy,
        int maxInFlightPerChannel,
        int channelQueueCapacity) {

    public static DeliveryConfig production() {
        return new DeliveryConfig(
                Duration.ofSeconds(2),
                new RetryPolicy(5, Duration.ofSeconds(1), Duration.ofSeconds(16)),
                1_000,
                100_000);
    }
}
