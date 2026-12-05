package kz.highload.notification.kafka;

import java.time.Duration;
import java.util.logging.Logger;
import kz.highload.notification.db.PgDelayedStore;
import kz.highload.notification.ops.Metrics;

/**
 * Runs in every worker pod: every 500 ms moves due delayed notifications from PostgreSQL into Kafka.
 * Safe with any number of pods thanks to FOR UPDATE SKIP LOCKED (see {@link PgDelayedStore#releaseDue}).
 */
public final class DelayedReleaser implements AutoCloseable {

    private static final Logger LOG = Logger.getLogger(DelayedReleaser.class.getName());

    private final PgDelayedStore store;
    private final KafkaNotificationQueue kafka;
    private final Metrics metrics;
    private final Thread loop;
    private volatile boolean running = true;

    public DelayedReleaser(PgDelayedStore store, KafkaNotificationQueue kafka, Metrics metrics) {
        this.store = store;
        this.kafka = kafka;
        this.metrics = metrics;
        this.loop = Thread.ofPlatform().name("delayed-releaser").daemon().unstarted(this::runLoop);
    }

    public void start() {
        loop.start();
    }

    private void runLoop() {
        while (running) {
            try {
                int released = store.releaseDue(100, kafka::publish);
                for (int i = 0; i < released; i++) {
                    metrics.increment("delayed_released");
                }
                if (released == 0) {
                    Thread.sleep(Duration.ofMillis(500));
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (RuntimeException e) {
                metrics.increment("delayed_release_errors");    // DB or Kafka down: rolled back, retried later
                LOG.warning("delayed release failed: " + e.getMessage());
                sleepQuietly();
            }
        }
    }

    private static void sleepQuietly() {
        try {
            Thread.sleep(Duration.ofSeconds(1));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() {
        running = false;
        loop.interrupt();
    }
}
