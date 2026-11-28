package kz.highload.notification.client;

import java.time.Duration;
import kz.highload.notification.resilience.RetryPolicy;

/**
 * Client resilience settings, identical for REST and gRPC.
 *
 * @param connectTimeout fail fast if the server is not reachable at all
 * @param requestTimeout per-attempt budget (REST request timeout / gRPC deadline). The API target
 *                       is p99 &lt; 100 ms, so 1 s means "something is clearly wrong"
 * @param retryPolicy    3 attempts, 50 ms base, 1 s cap: total worst case stays ~ 3-4 s, small enough
 *                       for a caller that is itself serving a user request
 */
public record ClientConfig(Duration connectTimeout, Duration requestTimeout, RetryPolicy retryPolicy) {

    public static ClientConfig defaults() {
        return new ClientConfig(
                Duration.ofMillis(500),
                Duration.ofSeconds(1),
                new RetryPolicy(3, Duration.ofMillis(50), Duration.ofSeconds(1)));
    }
}
