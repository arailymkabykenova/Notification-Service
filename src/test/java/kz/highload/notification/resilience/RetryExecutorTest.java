package kz.highload.notification.resilience;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.random.RandomGenerator;
import org.junit.jupiter.api.Test;

class RetryExecutorTest {

    private final List<Duration> sleeps = new ArrayList<>();
    private final RetryExecutor executor = new RetryExecutor(
            new RetryPolicy(3, Duration.ofMillis(50), Duration.ofMillis(500)),
            sleeps::add,
            RandomGenerator.of("L64X128MixRandom"));

    @Test
    void retriesTransientFailuresUntilSuccess() {
        AtomicInteger calls = new AtomicInteger();

        RetryExecutor.Attempted<String> outcome = executor.execute(() -> {
            if (calls.incrementAndGet() < 3) {
                throw new TransientFailureException("503");
            }
            return "ok";
        });

        assertEquals("ok", outcome.value());
        assertEquals(3, outcome.attempts());
        assertEquals(2, sleeps.size(), "slept between attempts, not after the last one");
    }

    @Test
    void doesNotRetryPermanentFailures() {
        AtomicInteger calls = new AtomicInteger();

        assertThrows(IllegalArgumentException.class, () -> executor.execute(() -> {
            calls.incrementAndGet();
            throw new IllegalArgumentException("400 bad request");
        }));

        assertEquals(1, calls.get());
        assertTrue(sleeps.isEmpty());
    }

    @Test
    void givesUpAfterMaxAttempts() {
        AtomicInteger calls = new AtomicInteger();

        RetriesExhaustedException error = assertThrows(RetriesExhaustedException.class, () -> executor.execute(() -> {
            calls.incrementAndGet();
            throw new TransientFailureException("timeout");
        }));

        assertEquals(3, calls.get());
        assertEquals(3, error.attempts());
    }

    @Test
    void waitsAtLeastAsLongAsServerRetryAfterHint() {
        AtomicInteger calls = new AtomicInteger();

        executor.execute(() -> {
            if (calls.incrementAndGet() == 1) {
                throw new TransientFailureException("429", Duration.ofSeconds(2), null);
            }
            return "ok";
        });

        assertEquals(Duration.ofSeconds(2), sleeps.get(0));
    }
}
