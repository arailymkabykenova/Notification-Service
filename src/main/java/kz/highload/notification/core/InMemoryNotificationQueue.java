package kz.highload.notification.core;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.DelayQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import kz.highload.notification.domain.Priority;

/**
 * Mock of Kafka notif.high / notif.low: two queues, HIGH is always drained first,
 * so a 50M-user campaign in LOW never delays an OTP in HIGH (isolation requirement).
 * Bounded: when full, {@link #offer} returns false instead of eating all memory.
 */
public final class InMemoryNotificationQueue implements NotificationQueue {

    private final DelayQueue<QueuedNotification> high = new DelayQueue<>();
    private final DelayQueue<QueuedNotification> low = new DelayQueue<>();
    private final AtomicInteger size = new AtomicInteger();
    private final int capacity;

    public InMemoryNotificationQueue(int capacity) {
        this.capacity = capacity;
    }

    @Override
    public boolean offer(QueuedNotification item) {
        if (size.incrementAndGet() > capacity) {
            size.decrementAndGet();
            return false;
        }
        queueFor(item.priority()).add(item);
        return true;
    }

    @Override
    public Optional<QueuedNotification> poll(Duration maxWait) throws InterruptedException {
        QueuedNotification item = high.poll();
        if (item == null) {
            item = low.poll();
        }
        if (item == null) {
            // idle: block on HIGH so a new OTP wakes us instantly; LOW is best-effort and may wait maxWait
            item = high.poll(maxWait.toNanos(), TimeUnit.NANOSECONDS);
        }
        if (item != null) {
            size.decrementAndGet();
        }
        return Optional.ofNullable(item);
    }

    @Override
    public int size() {
        return size.get();
    }

    private DelayQueue<QueuedNotification> queueFor(Priority priority) {
        return priority == Priority.HIGH ? high : low;
    }
}
