package kz.highload.notification.core;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.Delayed;
import java.util.concurrent.TimeUnit;
import kz.highload.notification.domain.Priority;

/**
 * Queue message: only the id travels, the full notification is in the repository.
 * Implements {@link Delayed} so a {@link java.util.concurrent.DelayQueue} holds it back until
 * {@code readyAt} - this is how {@code send_at} scheduling is mocked.
 */
public record QueuedNotification(String notificationId, Priority priority, Instant readyAt) implements Delayed {

    @Override
    public long getDelay(TimeUnit unit) {
        return unit.convert(Duration.between(Instant.now(), readyAt));
    }

    @Override
    public int compareTo(Delayed other) {
        return Long.compare(getDelay(TimeUnit.NANOSECONDS), other.getDelay(TimeUnit.NANOSECONDS));
    }
}
