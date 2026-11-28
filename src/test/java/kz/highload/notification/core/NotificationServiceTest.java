package kz.highload.notification.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import kz.highload.notification.domain.AcceptResult;
import kz.highload.notification.domain.Channel;
import kz.highload.notification.domain.NotificationStatus;
import kz.highload.notification.testsupport.ScriptedQueue;
import kz.highload.notification.testsupport.TestRequests;
import org.junit.jupiter.api.Test;

class NotificationServiceTest {

    private final InMemoryNotificationRepository repository = new InMemoryNotificationRepository();

    private NotificationService serviceWith(NotificationQueue queue) {
        Clock clock = Clock.systemUTC();
        return new NotificationService(
                new InMemoryIdempotencyStore(Duration.ofHours(24), clock), repository, queue, clock);
    }

    @Test
    void firstRequestIsQueued() {
        NotificationService service = serviceWith(ScriptedQueue.healthy());

        AcceptResult result = service.accept("order-1-delivered", TestRequests.orderDelivered("u-1"));

        assertEquals(NotificationStatus.QUEUED, result.status());
        assertFalse(result.replayed());
        assertEquals(1, repository.count());
    }

    @Test
    void sameKeySameBodyReturnsOriginalNotificationWithoutDuplicate() {
        ScriptedQueue queue = ScriptedQueue.healthy();
        NotificationService service = serviceWith(queue);

        AcceptResult first = service.accept("order-1-delivered", TestRequests.orderDelivered("u-1"));
        AcceptResult retry = service.accept("order-1-delivered", TestRequests.orderDelivered("u-1"));

        assertEquals(first.notificationId(), retry.notificationId());
        assertTrue(retry.replayed());
        assertEquals(1, repository.count());
        assertEquals(1, queue.offers(), "the retry must not be enqueued again");
    }

    @Test
    void sameKeyDifferentBodyIsConflict() {
        NotificationService service = serviceWith(ScriptedQueue.healthy());
        service.accept("key-1", TestRequests.orderDelivered("u-1"));

        assertThrows(IdempotencyConflictException.class,
                () -> service.accept("key-1", TestRequests.orderDelivered("u-2")));
    }

    @Test
    void concurrentRequestsWithOneKeyCreateExactlyOneNotification() throws Exception {
        NotificationService service = serviceWith(ScriptedQueue.healthy());
        List<Callable<AcceptResult>> sameRequestFiftyTimes = new ArrayList<>();
        for (int i = 0; i < 50; i++) {
            sameRequestFiftyTimes.add(() -> service.accept("race-key", TestRequests.orderDelivered("u-1")));
        }

        List<String> ids = new ArrayList<>();
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (Future<AcceptResult> future : executor.invokeAll(sameRequestFiftyTimes)) {
                ids.add(future.get().notificationId());
            }
        }

        assertEquals(1, Set.copyOf(ids).size());
        assertEquals(1, repository.count());
    }

    @Test
    void queueFullReleasesKeySoRetryIsProcessedAsNewRequest() {
        NotificationService service = serviceWith(ScriptedQueue.rejectingFirst(1));

        assertThrows(QueueFullException.class, () -> service.accept("key-1", TestRequests.orderDelivered("u-1")));
        assertEquals(0, repository.count(), "nothing half-saved after a rejected accept");

        AcceptResult retry = service.accept("key-1", TestRequests.orderDelivered("u-1"));
        assertFalse(retry.replayed());
        assertEquals(NotificationStatus.QUEUED, retry.status());
    }

    @Test
    void reportsEveryValidationProblemAtOnce() {
        NotificationService service = serviceWith(ScriptedQueue.healthy());
        var invalid = TestRequests.promo(" ", Set.<Channel>of());

        ValidationException error = assertThrows(ValidationException.class, () -> service.accept(null, invalid));

        assertEquals(3, error.violations().size(), error.violations().toString());
    }
}
