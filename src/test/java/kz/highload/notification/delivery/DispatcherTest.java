package kz.highload.notification.delivery;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Clock;
import java.time.Duration;
import java.util.EnumMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import kz.highload.notification.core.InMemoryIdempotencyStore;
import kz.highload.notification.core.InMemoryNotificationQueue;
import kz.highload.notification.core.InMemoryNotificationRepository;
import kz.highload.notification.core.NotificationService;
import kz.highload.notification.domain.Channel;
import kz.highload.notification.domain.NotificationStatus;
import kz.highload.notification.resilience.RetryPolicy;
import kz.highload.notification.resilience.TransientFailureException;
import kz.highload.notification.testsupport.Await;
import kz.highload.notification.testsupport.TestRequests;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class DispatcherTest {

    private static final DeliveryConfig FAST_DELIVERY = new DeliveryConfig(
            Duration.ofMillis(100), new RetryPolicy(3, Duration.ofMillis(10), Duration.ofMillis(50)), 10, 100);
    /** For the bulkhead test: push must stay "in flight" long enough to observe email finishing first. */
    private static final DeliveryConfig PATIENT_DELIVERY = new DeliveryConfig(
            Duration.ofSeconds(30), new RetryPolicy(1, Duration.ZERO, Duration.ZERO), 10, 100);
    private static final Duration WAIT = Duration.ofSeconds(5);

    private final InMemoryNotificationRepository repository = new InMemoryNotificationRepository();
    private final InMemoryNotificationQueue queue = new InMemoryNotificationQueue(100);
    private final InMemoryPreferenceStore preferences = new InMemoryPreferenceStore();
    private final DeadLetterQueue deadLetters = new DeadLetterQueue();
    private final NotificationService service = new NotificationService(
            new InMemoryIdempotencyStore(Duration.ofHours(1), Clock.systemUTC()), repository, queue, Clock.systemUTC());
    private Dispatcher dispatcher;

    private void startWith(ChannelProvider push, ChannelProvider email) {
        startWith(push, email, FAST_DELIVERY);
    }

    private void startWith(ChannelProvider push, ChannelProvider email, DeliveryConfig config) {
        ChannelProvider noOp = message -> { };
        Map<Channel, ChannelSender> senders = new EnumMap<>(Channel.class);
        senders.put(Channel.PUSH, new ChannelSender(Channel.PUSH, push, repository, config, deadLetters));
        senders.put(Channel.EMAIL, new ChannelSender(Channel.EMAIL, email, repository, config, deadLetters));
        senders.put(Channel.SMS, new ChannelSender(Channel.SMS, noOp, repository, config, deadLetters));
        dispatcher = new Dispatcher(queue, repository, preferences, senders, deadLetters);
        dispatcher.start();
    }

    @AfterEach
    void stop() {
        dispatcher.close();
    }

    private NotificationStatus awaitFinalStatus(String id) {
        Await.until(() -> repository.findById(id).orElseThrow().status().isFinal(), WAIT, "final status of " + id);
        return repository.findById(id).orElseThrow().status();
    }

    @Test
    void providerRecoversAfterTransientErrors() {
        AtomicInteger calls = new AtomicInteger();
        ChannelProvider flakyPush = message -> {
            if (calls.incrementAndGet() <= 2) {
                throw new TransientFailureException("APNs 503");
            }
        };
        startWith(flakyPush, message -> { });

        String id = service.accept("k1", TestRequests.orderDelivered("u-1")).notificationId();

        assertEquals(NotificationStatus.SENT, awaitFinalStatus(id));
        assertEquals(3, calls.get());
    }

    @Test
    void hangingProviderTimesOutAndEndsInDeadLetterQueue() {
        ChannelProvider hangingPush = message -> sleepQuietly(Duration.ofSeconds(10));
        startWith(hangingPush, message -> { });

        String id = service.accept("k1", TestRequests.orderDelivered("u-1")).notificationId();

        assertEquals(NotificationStatus.FAILED, awaitFinalStatus(id));
        assertEquals(1, deadLetters.snapshot().size());
    }

    @Test
    void slowChannelDoesNotBlockOtherChannel() {
        ChannelProvider hangingPush = message -> sleepQuietly(Duration.ofSeconds(10));
        startWith(hangingPush, message -> { }, PATIENT_DELIVERY);

        String pushId = service.accept("k1", TestRequests.orderDelivered("u-1")).notificationId();
        String emailId = service.accept("k2", TestRequests.promo("u-2", Set.of(Channel.EMAIL))).notificationId();

        Await.until(() -> repository.findById(emailId).orElseThrow().status() == NotificationStatus.SENT,
                Duration.ofSeconds(3), "email sent while push is still hanging");
        assertEquals(NotificationStatus.QUEUED, repository.findById(pushId).orElseThrow().status());
    }

    @Test
    void optedOutMarketingIsSkippedButTransactionalIsNot() {
        preferences.optOut("u-1", "promo", Channel.EMAIL);
        preferences.optOut("u-1", "order_status", Channel.PUSH);
        startWith(message -> { }, message -> { });

        String promoId = service.accept("k1", TestRequests.promo("u-1", Set.of(Channel.EMAIL))).notificationId();
        String orderId = service.accept("k2", TestRequests.orderDelivered("u-1")).notificationId();

        assertEquals(NotificationStatus.SKIPPED, awaitFinalStatus(promoId));
        assertEquals(NotificationStatus.SENT, awaitFinalStatus(orderId));
    }

    private static void sleepQuietly(Duration duration) {
        try {
            Thread.sleep(duration);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
