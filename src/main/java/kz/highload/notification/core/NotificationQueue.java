package kz.highload.notification.core;

import java.time.Duration;
import java.util.Optional;

/**
 * The buffer between "accepted" and "sent". Production: Kafka topics notif.high / notif.low.
 * Here: {@link InMemoryNotificationQueue}.
 */
public interface NotificationQueue {

    /** @return false if the queue is full (back-pressure: the API answers 503 / UNAVAILABLE) */
    boolean offer(QueuedNotification item);

    /** Next item that is due, HIGH priority first; waits at most {@code maxWait} when empty. */
    Optional<QueuedNotification> poll(Duration maxWait) throws InterruptedException;

    int size();
}
