package kz.highload.notification.resilience;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.random.RandomGenerator;
import org.junit.jupiter.api.Test;

class RetryPolicyTest {

    private final RetryPolicy policy = new RetryPolicy(5, Duration.ofMillis(100), Duration.ofMillis(1_000));

    @Test
    void ceilingDoublesAfterEachFailureUntilCap() {
        assertEquals(Duration.ofMillis(100), policy.backoffCeiling(1));
        assertEquals(Duration.ofMillis(200), policy.backoffCeiling(2));
        assertEquals(Duration.ofMillis(400), policy.backoffCeiling(3));
        assertEquals(Duration.ofMillis(800), policy.backoffCeiling(4));
        assertEquals(Duration.ofMillis(1_000), policy.backoffCeiling(5));
        assertEquals(Duration.ofMillis(1_000), policy.backoffCeiling(60));
    }

    @Test
    void jitteredDelayStaysWithinZeroAndCeiling() {
        RandomGenerator random = RandomGenerator.of("L64X128MixRandom");
        for (int attempt = 1; attempt <= 5; attempt++) {
            for (int sample = 0; sample < 1_000; sample++) {
                Duration delay = policy.backoff(attempt, random);
                assertTrue(!delay.isNegative() && delay.compareTo(policy.backoffCeiling(attempt)) <= 0,
                        "delay " + delay + " out of range for attempt " + attempt);
            }
        }
    }

    @Test
    void rejectsNonsenseConfiguration() {
        assertThrows(IllegalArgumentException.class, () -> new RetryPolicy(0, Duration.ZERO, Duration.ZERO));
        assertThrows(IllegalArgumentException.class,
                () -> new RetryPolicy(3, Duration.ofSeconds(2), Duration.ofSeconds(1)));
    }
}
