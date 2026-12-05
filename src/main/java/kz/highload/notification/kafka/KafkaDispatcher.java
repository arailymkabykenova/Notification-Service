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
 *           else        -> ChannelSender.deliverWithPermit: retry(breaker(timeout(provider)))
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
    private final Metrics metrics;
    private final Clock clock;
    private final ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final Thread loop;
    private volatile int assignedPartitions;      // read from metrics: a pod with 0 partitions does nothing
    private volatile double lagMax;               // records this pod is behind on its partitions

    public KafkaDispatcher(String bootstrapServers, String topic, String groupId,
                           NotificationRepository repository, PreferenceStore preferences,
                           Map<Channel, ChannelSender> senders, Metrics metrics, Clock clock) {
        this.consumer = new KafkaConsumer<>(consumerConfig(bootstrapServers, groupId));
        this.topic = topic;
        this.repository = repository;
        this.preferences = preferences;
        this.senders = Map.copyOf(senders);
        this.metrics = metrics;
        this.clock = clock;
        this.loop = Thread.ofPlatform().name("kafka-dispatcher").unstarted(this::runLoop);
        metrics.gauge("kafka_assigned_partitions", () -> assignedPartitions);
        metrics.gauge("kafka_consumer_lag_max", () -> lagMax);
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
                for (Future<?> task : batch) {
                    task.get();                       // handle() never throws: failures are recorded inside
                }
                consumer.commitSync();
                metrics.increment("kafka_batches_committed");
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
                metrics.increment("consumer_unknown_id");   // API rolled back after publishing: nothing to send
                return;
            }
            Notification notification = found.get();
            for (Channel channel : notification.request().channels()) {
                NotificationStatus status = notification.deliveries().get(channel);
                if (status != null && status.isFinal()) {
                    metrics.increment("consumer_duplicate_skipped");   // redelivery: already done, do not resend
                    continue;
                }
                route(notification, channel);
            }
            double ms = Duration.between(notification.createdAt(), clock.instant()).toNanos() / 1e6;
            metrics.recordMillis("delivery_latency_ms", ms);            // accepted by API -> sent by worker
            metrics.increment("notifications_processed");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (RuntimeException e) {
            metrics.increment("consumer_errors");                       // e.g. PostgreSQL down
            LOG.warning("cannot process " + notificationId + ": " + e.getMessage());
        }
    }

    private void route(Notification notification, Channel channel) throws InterruptedException {
        var request = notification.request();
        boolean allowed = request.priority() == Priority.HIGH
                || preferences.isEnabled(request.userId(), request.category(), channel);
        if (!allowed) {
            repository.update(notification.id(), current -> current.withDelivery(channel, NotificationStatus.SKIPPED));
            metrics.increment("deliveries_skipped");
            return;
        }
        NotificationStatus result = senders.get(channel).deliverWithPermit(notification);
        metrics.increment(result == NotificationStatus.SENT ? "deliveries_sent" : "deliveries_failed");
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
