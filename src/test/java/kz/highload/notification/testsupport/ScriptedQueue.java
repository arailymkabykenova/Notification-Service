package kz.highload.notification.testsupport;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import kz.highload.notification.core.InMemoryNotificationQueue;
import kz.highload.notification.core.NotificationQueue;
import kz.highload.notification.core.QueuedNotification;

/**
 * Fault injection around the real queue:
 * rejects the first {@code rejectFirst} offers (simulates "queue full" -> 503) and
 * delays the first {@code slowFirst} offers (simulates a slow server -> client timeout).
 */
public final class ScriptedQueue implements NotificationQueue {

    private final NotificationQueue delegate = new InMemoryNotificationQueue(1_000);
    private final AtomicInteger offers = new AtomicInteger();
    private final int rejectFirst;
    private final int slowFirst;
    private final Duration slowDelay;

    private ScriptedQueue(int rejectFirst, int slowFirst, Duration slowDelay) {
        this.rejectFirst = rejectFirst;
        this.slowFirst = slowFirst;
        this.slowDelay = slowDelay;
    }

    public static ScriptedQueue healthy() {
        return new ScriptedQueue(0, 0, Duration.ZERO);
    }

    public static ScriptedQueue rejectingFirst(int count) {
        return new ScriptedQueue(count, 0, Duration.ZERO);
    }

    public static ScriptedQueue slowOnFirst(int count, Duration delay) {
        return new ScriptedQueue(0, count, delay);
    }

    @Override
    public boolean offer(QueuedNotification item) {
        int number = offers.incrementAndGet();
        if (number <= rejectFirst) {
            return false;
        }
        if (number <= slowFirst) {
            sleep(slowDelay);
        }
        return delegate.offer(item);
    }

    @Override
    public Optional<QueuedNotification> poll(Duration maxWait) throws InterruptedException {
        return delegate.poll(maxWait);
    }

    @Override
    public int size() {
        return delegate.size();
    }

    public int offers() {
        return offers.get();
    }

    private static void sleep(Duration duration) {
        try {
            Thread.sleep(duration);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
