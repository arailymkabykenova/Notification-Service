package kz.highload.notification.resilience;

import java.time.Duration;
import java.util.random.RandomGenerator;

/**
 * Exponential backoff with full jitter.
 *
 * <p>Delay before retry n is a random value in [0, min(maxDelay, baseDelay * 2^(n-1))].
 * Exponential growth gives a struggling server time to recover; jitter spreads
 * thousands of clients so they do not retry in the same millisecond (retry storm).
 *
 * @param maxAttempts total attempts including the first one
 */
public record RetryPolicy(int maxAttempts, Duration baseDelay, Duration maxDelay) {

    private static final int MAX_SHIFT = 30;

    public RetryPolicy {
        if (maxAttempts < 1) {
            throw new IllegalArgumentException("maxAttempts must be >= 1");
        }
        if (baseDelay.isNegative() || maxDelay.compareTo(baseDelay) < 0) {
            throw new IllegalArgumentException("need 0 <= baseDelay <= maxDelay");
        }
    }

    public static RetryPolicy noRetries() {
        return new RetryPolicy(1, Duration.ZERO, Duration.ZERO);
    }

    /** Upper bound of the jittered delay after the given failed attempt (1-based). */
    public Duration backoffCeiling(int failedAttempt) {
        long exponential = baseDelay.toMillis() << Math.min(failedAttempt - 1, MAX_SHIFT);
        return Duration.ofMillis(Math.min(exponential, maxDelay.toMillis()));
    }

    public Duration backoff(int failedAttempt, RandomGenerator random) {
        long ceilingMillis = backoffCeiling(failedAttempt).toMillis();
        return Duration.ofMillis(random.nextLong(ceilingMillis + 1));
    }
}
