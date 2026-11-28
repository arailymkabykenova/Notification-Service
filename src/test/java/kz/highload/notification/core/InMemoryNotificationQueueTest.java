package kz.highload.notification.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.Instant;
import kz.highload.notification.domain.Priority;
import org.junit.jupiter.api.Test;

class InMemoryNotificationQueueTest {

    private static final Duration NO_WAIT = Duration.ofMillis(1);

    @Test
    void highPriorityOvertakesEarlierLowPriority() throws InterruptedException {
        var queue = new InMemoryNotificationQueue(10);
        queue.offer(new QueuedNotification("campaign-1", Priority.LOW, Instant.now()));
        queue.offer(new QueuedNotification("campaign-2", Priority.LOW, Instant.now()));
        queue.offer(new QueuedNotification("otp-1", Priority.HIGH, Instant.now()));

        assertEquals("otp-1", queue.poll(NO_WAIT).orElseThrow().notificationId());
        assertEquals("campaign-1", queue.poll(NO_WAIT).orElseThrow().notificationId());
    }

    @Test
    void scheduledItemIsInvisibleUntilSendAt() throws InterruptedException {
        var queue = new InMemoryNotificationQueue(10);
        queue.offer(new QueuedNotification("later", Priority.HIGH, Instant.now().plusSeconds(60)));

        assertTrue(queue.poll(NO_WAIT).isEmpty());
        assertEquals(1, queue.size());
    }

    @Test
    void rejectsWhenFull() {
        var queue = new InMemoryNotificationQueue(1);

        assertTrue(queue.offer(new QueuedNotification("a", Priority.HIGH, Instant.now())));
        assertFalse(queue.offer(new QueuedNotification("b", Priority.HIGH, Instant.now())));
    }
}
