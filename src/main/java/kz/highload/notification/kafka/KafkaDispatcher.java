package kz.highload.notification.kafka;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Logger;
import kz.highload.notification.core.NotificationRepository;
import kz.highload.notification.delivery.ChannelSender;
import kz.highload.notification.delivery.PreferenceStore;
import kz.highload.notification.domain.Channel;
import kz.highload.notification.domain.Notification;
import kz.highload.notification.domain.NotificationStatus;
import kz.highload.notification.domain.Priority;
import kz.highload.notification.ops.Metrics;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

/**
 * SIS #4 worker: the Dispatcher of SIS #2, fed by Kafka instead of an in-memory queue.
 * Runs in the worker pods (APP_MODE=worker); all worker pods share the consumer group {@code dispatcher},
 * so Kafka gives each pod its own subset of the topic's partitions.
 *
 * <pre>
 * loop:
 *   records = poll()                       up to 100 notification ids
 *   for each id, in parallel (virtual threads):
 *       notification = PostgreSQL          (written by the API before it published the id)
 *       for each channel NOT already final:   <- idempotent consumer
 *           opted out?  -> SKIPPED            (PreferenceStore: Redis cache -> PostgreSQL)
 *           else        -> ChannelSender.attemptOnce: breaker(timeout(provider)), one attempt
 *       write the statuses of all channels in ONE transaction; transient failure -> retry topic
 *   wait for the whole batch
 *   commitSync()                           offsets are committed only AFTER the work is done
 * </pre>
 *
 * <b>At-least-once.</b> If a pod dies after sending but before the commit, Kafka hands the same ids to another
 * pod. That is why processing is <b>idempotent</b>: channels whose status is already final (SENT, FAILED,
 * SKIPPED) are not sent again, so a redelivered message does not produce a second push.
 * (The remaining gap — provider called, pod killed before the status write — is the reason exactly-once
 * delivery to an external system is impossible, lecture 10; the provider-side idempotency key is the fix.)
 *
 * <b>Two instances per worker pod (SIS #4 fix after experiment 1).</b>
 * <ul>
 *   <li>main: topic {@code notifications}, group {@code dispatcher}, FAST path: one attempt per channel;
 *       a transient failure sends the id to {@code notifications.retry} instead of sleeping in the batch;</li>
 *   <li>retry: topic {@code notifications.retry}, group {@code dispatcher-retry}, SLOW path: the full SIS #2
 *       retry policy (5 attempts, exponential backoff with jitter). Only ~2 % of the traffic gets here,
 *       so its backoff no longer blocks the main stream.</li>
 * </ul>
 *
 * <b>Scaling limit.</b> One partition is read by at most one consumer of the group: with 6 partitions, a 7th
 * worker pod gets nothing. Worker scale-out is capped by the partition count.
 */
public final class KafkaDispatcher implements AutoCloseable {

    private static final Logger LOG = Logger.getLogger(KafkaDispatcher.class.getName());

    private final KafkaConsumer<String, String> consumer;
    private final String topic;
    private final NotificationRepository repository;
    private final PreferenceStore preferences;
    private final Map<Channel, ChannelSender> senders;
    private final KafkaNotificationQueue retryTopic;   // null = slow path (this IS the retry consumer)
    private final String prefix;                        // "" for main, "retry_" for the retry consumer
    private volatile KafkaNotificationQueue selfTopic;  // retry consumer: publisher of its own topic
    private final Metrics metrics;
    private final Clock clock;
    private final ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final Thread loop;
    private volatile int assignedPartitions;      // read from metrics: a pod with 0 partitions does nothing
    private volatile double lagMax;               // records this pod is behind on its partitions

    public KafkaDispatcher(String bootstrapServers, String topic, String groupId,
                           NotificationRepository repository, PreferenceStore preferences,
                           Map<Channel, ChannelSender> senders, KafkaNotificationQueue retryTopic,
                           Metrics metrics, Clock clock) {
        this.consumer = new KafkaConsumer<>(consumerConfig(bootstrapServers, groupId));
        this.topic = topic;
        this.repository = repository;
        this.preferences = preferences;
        this.senders = Map.copyOf(senders);
        this.retryTopic = retryTopic;
        this.prefix = retryTopic == null ? "retry_" : "";
        this.metrics = metrics;
        this.clock = clock;
        this.loop = Thread.ofPlatform().name("kafka-" + groupId).unstarted(this::runLoop);
        metrics.gauge(prefix + "kafka_assigned_partitions", () -> assignedPartitions);
        metrics.gauge(prefix + "kafka_consumer_lag_max", () -> lagMax);
    }

    static Properties consumerConfig(String bootstrapServers, String groupId) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        p.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");      // we commit after processing
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");    // a new group starts from the beginning
        p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "100");
        return p;
    }

    /** For the retry consumer: where to put a notification whose processing failed (its own topic). */
    public void requeueTo(KafkaNotificationQueue ownTopic) {
        this.selfTopic = ownTopic;
    }

    public void start() {
        loop.start();
    }

    private void runLoop() {
        try {
            consumer.subscribe(List.of(topic));
            while (running.get()) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                observeConsumer();
                if (records.isEmpty()) {
                    continue;
                }
                List<Future<?>> batch = new ArrayList<>();
                for (ConsumerRecord<String, String> record : records) {
                    batch.add(workers.submit(() -> handle(record.value())));
                }
                boolean allDone = true;
                for (Future<?> task : batch) {
                    try {
                        task.get();
                    } catch (java.util.concurrent.ExecutionException notRequeued) {
                        allDone = false;              // an id could be neither processed nor requeued
                    }
                }
                if (!allDone) {
                    // do NOT commit: rewind to the last committed offsets, Kafka delivers this batch again
                    metrics.increment(prefix + "batches_redelivered");
                    var assigned = consumer.assignment();
                    consumer.committed(assigned).forEach((partition, offset) -> {
                        if (offset != null) {
                            consumer.seek(partition, offset.offset());
                        } else {
                            consumer.seekToBeginning(List.of(partition));   // nothing committed yet
                        }
                    });
                    continue;
                }
                consumer.commitSync();
                metrics.increment(prefix + "kafka_batches_committed");
            }
        } catch (WakeupException shuttingDown) {
            // close() called wakeup(): leave the loop; offsets of finished batches are already committed
        } catch (Exception unexpected) {
            LOG.severe("dispatcher loop stopped: " + unexpected);
        } finally {
            consumer.close(Duration.ofSeconds(5));    // leaves the group -> partitions rebalance to other pods
        }
    }

    /** KafkaConsumer is single-threaded: read its state here, in the loop, and publish it for /metrics. */
    private void observeConsumer() {
        assignedPartitions = consumer.assignment().size();
        consumer.metrics().forEach((name, metric) -> {
            if ("records-lag-max".equals(name.name()) && metric.metricValue() instanceof Double value && !value.isNaN()) {
                lagMax = value;
            }
        });
    }

    void handle(String notificationId) {
        try {
            var found = repository.findById(notificationId);
            if (found.isEmpty()) {
                metrics.increment(prefix + "consumer_unknown_id");   // API rolled back after publishing
                return;
            }
            Notification notification = found.get();
            boolean retryLater = false;
            Map<Channel, NotificationStatus> results = new java.util.EnumMap<>(Channel.class);
            for (Channel channel : notification.request().channels()) {
                NotificationStatus status = notification.deliveries().get(channel);
                if (status != null && status.isFinal()) {
                    metrics.increment(prefix + "consumer_duplicate_skipped");   // already done: do not resend
                    continue;
                }
                Outcome outcome = route(notification, channel);
                if (outcome.retryLater()) {
                    retryLater = true;                      // transient failure: goes to the retry topic
                } else if (outcome.toWrite() != null) {
                    results.put(channel, outcome.toWrite()); // collected, written once below
                }
            }
            if (!results.isEmpty()) {
                // ONE transaction for all channels of this notification instead of one per channel
                repository.update(notificationId, current -> {
                    Notification next = current;
                    for (var entry : results.entrySet()) {
                        next = next.withDelivery(entry.getKey(), entry.getValue());
                    }
                    return next;
                });
            }
            if (retryLater) {
                retryTopic.publish(notificationId);   // acked BEFORE this batch's offsets are committed
                metrics.increment("retry_enqueued");
                return;
            }
            double ms = Duration.between(notification.createdAt(), clock.instant()).toNanos() / 1e6;
            metrics.recordMillis(prefix + "delivery_latency_ms", ms);   // accepted by API -> final status
            metrics.increment(prefix + "notifications_processed");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (RuntimeException e) {
            // e.g. PostgreSQL busy (no pool connection within 2 s). The offset of this batch WILL be committed,
            // so the id must not be dropped: hand it to the retry topic (at-least-once). Measured: without this,
            // 2 of ~51,000 notifications stayed QUEUED forever under load.
            metrics.increment(prefix + "consumer_errors");
            LOG.warning("cannot process " + notificationId + ", sending to retry topic: " + e.getMessage());
            requeue(notificationId);
        }
    }

    private void requeue(String notificationId) {
        try {
            retryOrSelf().publish(notificationId);
            metrics.increment(prefix + "requeued_after_error");
        } catch (RuntimeException kafkaDown) {
            // Kafka is down as well: let the exception stop the batch BEFORE the commit, Kafka redelivers it
            throw new IllegalStateException("cannot requeue " + notificationId, kafkaDown);
        }
    }

    /** Main consumer requeues to the retry topic; the retry consumer requeues to its own topic. */
    private KafkaNotificationQueue retryOrSelf() {
        return retryTopic != null ? retryTopic : selfTopic;
    }

    /**
     * What happened to one channel.
     * @param toWrite    status to write in the per-notification transaction, or null if nothing to write
     * @param retryLater true = transient failure on the fast path, hand the notification to the retry topic
     */
    private record Outcome(NotificationStatus toWrite, boolean retryLater) {
        static final Outcome RETRY = new Outcome(null, true);
        static final Outcome ALREADY_WRITTEN = new Outcome(null, false);

        static Outcome write(NotificationStatus status) {
            return new Outcome(status, false);
        }
    }

    private Outcome route(Notification notification, Channel channel) throws InterruptedException {
        var request = notification.request();
        boolean allowed = request.priority() == Priority.HIGH || checkPreference(request, channel);
        if (!allowed) {
            metrics.increment("deliveries_skipped");
            return Outcome.write(NotificationStatus.SKIPPED);
        }
        ChannelSender sender = senders.get(channel);
        if (retryTopic == null) {                                 // slow path: full retry policy, writes itself
            NotificationStatus result = sender.deliverWithPermit(notification);
            metrics.increment(result == NotificationStatus.SENT ? "deliveries_sent" : "deliveries_failed");
            return Outcome.ALREADY_WRITTEN;
        }
        return switch (sender.attemptOnce(notification)) {      // fast path: one attempt, nothing written yet
            case SENT -> {
                metrics.increment("deliveries_sent");
                yield Outcome.write(NotificationStatus.SENT);
            }
            case FAILED -> {
                metrics.increment("deliveries_failed");
                yield Outcome.write(NotificationStatus.FAILED);
            }
            case RETRY_LATER -> Outcome.RETRY;
        };
    }

    private boolean checkPreference(kz.highload.notification.domain.NotificationRequest request, Channel channel) {
        long start = System.nanoTime();
        boolean enabled = preferences.isEnabled(request.userId(), request.category(), channel);
        metrics.recordMillis("preference_lookup_ms", (System.nanoTime() - start) / 1e6);   // cache vs database
        return enabled;
    }

    /** Graceful shutdown: finish the current batch, commit, leave the group. */
    @Override
    public void close() {
        running.set(false);
        consumer.wakeup();
        try {
            loop.join(Duration.ofSeconds(20).toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        workers.shutdown();
    }
}
