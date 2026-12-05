package kz.highload.notification.delivery;

import java.util.Locale;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import kz.highload.notification.core.NotificationRepository;
import kz.highload.notification.domain.Channel;
import kz.highload.notification.domain.Notification;
import kz.highload.notification.domain.NotificationStatus;
import kz.highload.notification.resilience.CircuitBreaker;
import kz.highload.notification.resilience.RetryExecutor;
import kz.highload.notification.resilience.TimeLimiter;
import kz.highload.notification.resilience.TransientFailureException;

/**
 * One sender per channel = bulkhead (SIS #1): its own queue and its own concurrency limit,
 * so a slow SMS provider can exhaust only SMS permits, never push or email.
 * Production: a consumer group on Kafka topic ch.push / ch.email / ch.sms.
 *
 * <p>Every provider call is wrapped in timeout (TimeLimiter) + retry with backoff (RetryExecutor).
 * Failures after the last retry go to the DLQ and the channel is marked FAILED.
 */
public final class ChannelSender implements AutoCloseable {

    private final Channel channel;
    private final ChannelProvider provider;
    private final NotificationRepository repository;
    private final RetryExecutor retryExecutor;
    private final TimeLimiter timeLimiter;
    private final DeadLetterQueue deadLetters;
    private final BlockingQueue<String> pendingIds;
    private final Semaphore permits;
    private final CircuitBreaker breaker;   // SIS #4: one breaker per channel provider
    private final ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
    private final Thread loop;

    public ChannelSender(
            Channel channel,
            ChannelProvider provider,
            NotificationRepository repository,
            DeliveryConfig config,
            DeadLetterQueue deadLetters) {
        this(channel, provider, repository, config, deadLetters,
                CircuitBreaker.withDefaults("provider-" + channel.name().toLowerCase(Locale.ROOT)));
    }

    public ChannelSender(
            Channel channel,
            ChannelProvider provider,
            NotificationRepository repository,
            DeliveryConfig config,
            DeadLetterQueue deadLetters,
            CircuitBreaker breaker) {
        this.breaker = breaker;
        this.channel = channel;
        this.provider = provider;
        this.repository = repository;
        this.retryExecutor = new RetryExecutor(config.retryPolicy());
        this.timeLimiter = new TimeLimiter(config.providerTimeout());
        this.deadLetters = deadLetters;
        this.pendingIds = new LinkedBlockingQueue<>(config.channelQueueCapacity());
        this.permits = new Semaphore(config.maxInFlightPerChannel());
        String threadName = "sender-" + channel.name().toLowerCase(Locale.ROOT);
        this.loop = Thread.ofPlatform().name(threadName).daemon().unstarted(this::runLoop);
    }

    public void start() {
        loop.start();
    }

    /** @return false when this channel's buffer is full */
    public boolean submit(String notificationId) {
        return pendingIds.offer(notificationId);
    }

    private void runLoop() {
        try {
            while (!Thread.currentThread().isInterrupted()) {
                String notificationId = pendingIds.take();
                permits.acquire();
                workers.execute(() -> sendWithPermit(notificationId));
            }
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
        }
    }

    private void sendWithPermit(String notificationId) {
        try {
            repository.findById(notificationId).ifPresent(this::send);
        } finally {
            permits.release();
        }
    }

    private void send(Notification notification) {
        deliver(notification);
    }

    /**
     * Sends one notification on this channel NOW, on the caller's thread, and records the result.
     * Used by the SIS #2 in-memory pipeline (via the sender loop) and by the SIS #4 Kafka worker,
     * which must know the outcome before it commits the Kafka offset (at-least-once).
     *
     * Order of the wrappers: retry( breaker( timeout( provider.send ) ) ).
     * When the breaker is OPEN it throws CircuitOpenException, which is NOT a transient failure,
     * so the retry loop stops at once: fail fast instead of 5 attempts × 2 s against a dead provider.
     */
    public NotificationStatus deliver(Notification notification) {
        DeliveryMessage message = render(notification);
        try {
            retryExecutor.execute(() -> {
                breaker.run(() -> timeLimiter.run(() -> provider.send(message)));
                return message;
            });
            record(notification.id(), NotificationStatus.SENT);
            return NotificationStatus.SENT;
        } catch (RuntimeException failure) {
            // RetriesExhaustedException, a permanent provider error, or CircuitOpenException (fail fast)
            deadLetters.add(new DeadLetterQueue.DeadLetter(notification.id(), channel, failure.getMessage()));
            record(notification.id(), NotificationStatus.FAILED);
            return NotificationStatus.FAILED;
        }
    }

    /** Result of {@link #attemptOnce}. */
    public enum Attempt { SENT, FAILED, RETRY_LATER }

    /**
     * SIS #4 fast path for the Kafka worker: ONE attempt, no retry loop, no backoff sleep.
     * <ul>
     *   <li>success                         -> SENT</li>
     *   <li>transient failure (503, timeout) -> RETRY_LATER: nothing recorded, the caller hands the
     *       notification to the retry topic, where the full retry policy runs (slow path)</li>
     *   <li>circuit open / permanent error  -> FAILED (dead letter)</li>
     * </ul>
     * The status is NOT written to the database here: the caller collects the results of all channels and
     * writes them in ONE transaction (experiment 2: per-channel writes saturated the PostgreSQL pool).
     * Why: with retries inline, one 2 % failure made the whole Kafka batch wait up to 1-2 s of backoff
     * (head-of-line blocking, measured in experiment 1). Now the batch waits only for real sends.
     */
    public Attempt attemptOnce(Notification notification) throws InterruptedException {
        DeliveryMessage message = render(notification);
        permits.acquire();
        try {
            breaker.run(() -> timeLimiter.run(() -> provider.send(message)));
            return Attempt.SENT;                       // NOT written here: the worker writes all channels at once
        } catch (TransientFailureException transientFailure) {
            return Attempt.RETRY_LATER;
        } catch (RuntimeException failure) {
            deadLetters.add(new DeadLetterQueue.DeadLetter(notification.id(), channel, failure.getMessage()));
            return Attempt.FAILED;
        } finally {
            permits.release();
        }
    }

    /** Bulkhead for synchronous callers: at most maxInFlightPerChannel deliveries at once per channel. */
    public NotificationStatus deliverWithPermit(Notification notification) throws InterruptedException {
        permits.acquire();
        try {
            return deliver(notification);
        } finally {
            permits.release();
        }
    }

    public CircuitBreaker breaker() {
        return breaker;
    }

    private DeliveryMessage render(Notification notification) {
        String body = notification.request().templateId() + " " + notification.request().params();
        return new DeliveryMessage(notification.id(), notification.request().userId(), channel, body);
    }

    private void record(String notificationId, NotificationStatus status) {
        repository.update(notificationId, current -> current.withDelivery(channel, status));
    }

    @Override
    public void close() {
        loop.interrupt();
        workers.shutdownNow();
        timeLimiter.close();
    }
}
