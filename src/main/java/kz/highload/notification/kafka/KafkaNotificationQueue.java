package kz.highload.notification.kafka;

import java.time.Clock;
import java.time.Duration;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import kz.highload.notification.core.NotificationQueue;
import kz.highload.notification.core.QueuedNotification;
import kz.highload.notification.db.PgDelayedStore;
import kz.highload.notification.ops.Metrics;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * SIS #4: the {@link NotificationQueue} port backed by Kafka (producer side, used by the API pods).
 *
 * <p>{@code NotificationService} did not change: it still calls {@code queue.offer(...)}; only the adapter
 * behind the port is new (the same ports & adapters idea as PostgreSQL in SIS #3).
 *
 * <p>Durability before the 202: {@code offer} waits until Kafka acknowledged the record ({@code acks=all},
 * idempotent producer). Only then does the API answer 202 "accepted". If Kafka does not acknowledge within
 * {@code sendTimeout}, {@code offer} returns false and {@code NotificationService} rolls back and answers
 * 503 + Retry-After (load shedding instead of pretending we accepted something we may lose).
 *
 * <p>Message: key = notification id (spreads load evenly over the partitions), value = notification id.
 * The worker reads the full notification from PostgreSQL, so the message stays tiny and never stale.
 */
public final class KafkaNotificationQueue implements NotificationQueue, AutoCloseable {

    private final KafkaProducer<String, String> producer;
    private final String topic;
    private final Duration sendTimeout;
    private final PgDelayedStore delayed;
    private final Clock clock;
    private final Metrics metrics;

    public KafkaNotificationQueue(String bootstrapServers, String topic, Duration sendTimeout,
                                  PgDelayedStore delayed, Clock clock, Metrics metrics) {
        this.producer = new KafkaProducer<>(producerConfig(bootstrapServers, sendTimeout));
        this.topic = topic;
        this.sendTimeout = sendTimeout;
        this.delayed = delayed;
        this.clock = clock;
        this.metrics = metrics;
    }

    static Properties producerConfig(String bootstrapServers, Duration sendTimeout) {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.ACKS_CONFIG, "all");                       // written to all in-sync replicas
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");        // producer retries never duplicate
        p.put(ProducerConfig.LINGER_MS_CONFIG, "5");                    // tiny batching window
        int ms = (int) sendTimeout.toMillis();
        p.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, String.valueOf(ms));          // broker down: fail fast
        p.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, String.valueOf(ms));
        p.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, String.valueOf(ms + 10)); // must be >= linger + request timeout
        return p;
    }

    @Override
    public boolean offer(QueuedNotification item) {
        try {
            if (item.readyAt().isAfter(clock.instant().plusSeconds(1))) {
                delayed.schedule(item.notificationId(), item.readyAt());  // released later by DelayedReleaser
                metrics.increment("delayed_scheduled");
                return true;
            }
            publish(item.notificationId());
            return true;
        } catch (RuntimeException failure) {
            metrics.increment("kafka_publish_failed");
            return false;                                     // -> 503 + Retry-After, client retries
        }
    }

    /** Synchronous publish: returns only after Kafka acknowledged, throws otherwise. */
    public void publish(String notificationId) {
        long start = System.nanoTime();
        try {
            producer.send(new ProducerRecord<>(topic, notificationId, notificationId))
                    .get(sendTimeout.toMillis(), TimeUnit.MILLISECONDS);
            metrics.recordMillis("kafka_publish_ms", (System.nanoTime() - start) / 1e6);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while publishing", e);
        } catch (Exception e) {
            throw new IllegalStateException("kafka publish failed: " + e.getMessage(), e);
        }
    }

    @Override
    public Optional<QueuedNotification> poll(Duration maxWait) {
        throw new UnsupportedOperationException("with Kafka the worker pods consume (KafkaDispatcher)");
    }

    @Override
    public int size() {
        return -1;   // unknown on the producer side; consumer lag is the real "queue size" (kafka-consumer-groups)
    }

    @Override
    public void close() {
        producer.close(Duration.ofSeconds(5));                // flushes records still in the send buffer
    }
}
