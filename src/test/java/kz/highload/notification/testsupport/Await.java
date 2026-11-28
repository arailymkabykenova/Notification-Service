package kz.highload.notification.testsupport;

import static org.junit.jupiter.api.Assertions.fail;

import java.time.Duration;
import java.time.Instant;
import java.util.function.BooleanSupplier;

/** Polls a condition for asynchronous code (dispatcher, senders) instead of fixed sleeps. */
public final class Await {

    private static final Duration POLL_INTERVAL = Duration.ofMillis(10);

    private Await() {
    }

    public static void until(BooleanSupplier condition, Duration timeout, String description) {
        Instant deadline = Instant.now().plus(timeout);
        while (!condition.getAsBoolean()) {
            if (Instant.now().isAfter(deadline)) {
                fail("timed out after " + timeout.toMillis() + " ms waiting for: " + description);
            }
            try {
                Thread.sleep(POLL_INTERVAL);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                fail("interrupted");
            }
        }
    }
}
