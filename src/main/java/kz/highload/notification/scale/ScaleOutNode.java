package kz.highload.notification.scale;

import java.sql.Connection;
import java.time.Clock;
import java.time.Duration;
import java.util.EnumMap;
import java.util.Locale;
import java.util.Map;
import java.util.function.BooleanSupplier;
import java.util.logging.Logger;
import java.util.random.RandomGenerator;
import javax.sql.DataSource;
import kz.highload.notification.cache.CachedPreferenceStore;
import kz.highload.notification.cache.RedisIdempotencyStore;
import kz.highload.notification.core.NotificationService;
import kz.highload.notification.db.Databases;
import kz.highload.notification.db.DbConfig;
import kz.highload.notification.db.PgDelayedStore;
import kz.highload.notification.db.PgNotificationRepository;
import kz.highload.notification.db.PgPreferenceStore;
import kz.highload.notification.delivery.ChannelSender;
import kz.highload.notification.delivery.DeadLetterQueue;
import kz.highload.notification.delivery.DeliveryConfig;
import kz.highload.notification.delivery.PreferenceStore;
import kz.highload.notification.delivery.SimulatedProvider;
import kz.highload.notification.domain.Channel;
import kz.highload.notification.kafka.DelayedReleaser;
import kz.highload.notification.kafka.KafkaDispatcher;
import kz.highload.notification.kafka.KafkaNotificationQueue;
import kz.highload.notification.ops.Metrics;
import kz.highload.notification.ops.OpsServer;
import kz.highload.notification.resilience.CircuitBreaker;
import kz.highload.notification.transport.rest.JsonCodec;
import kz.highload.notification.transport.rest.RestServer;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

/**
 * SIS #4 composition root: the same jar runs as one of two Kubernetes Deployments.
 *
 * <pre>
 *   APP_MODE=api     REST :8080 ──► NotificationService ──► Redis (idempotency keys)
 *                                                       ──► PostgreSQL (notification row)
 *                                                       ──► Kafka topic "notifications" (id)    -> 202
 *
 *   APP_MODE=worker  Kafka consumer group "dispatcher" ──► KafkaDispatcher
 *                                                        ──► preferences: Redis cache → PostgreSQL replica
 *                                                        ──► ChannelSender: retry(breaker(timeout(provider)))
 *                                                        ──► PostgreSQL (statuses)
 *                    transient provider failure ──► topic "notifications.retry" ──► retry consumer
 *                                                   (group "dispatcher-retry", full retry policy)
 *                    DelayedReleaser: due delayed notifications PostgreSQL ──► Kafka
 * </pre>
 *
 * Both modes are STATELESS: everything that must survive a pod or be seen by another pod lives in Redis,
 * PostgreSQL or Kafka. That is what lets Kubernetes add, remove and restart pods freely (HPA, rolling update).
 */
public final class ScaleOutNode implements AutoCloseable {

    private static final Logger LOG = Logger.getLogger(ScaleOutNode.class.getName());

    private final ScaleOutConfig config;
    private final Databases databases;
    private final JedisPool redis;
    private final KafkaNotificationQueue kafka;
    private final RestServer rest;               // api only
    private final KafkaDispatcher dispatcher;    // worker only: main topic, fast path
    private final KafkaDispatcher retrier;       // worker only: retry topic, full retry policy
    private final KafkaNotificationQueue retryTopic;
    private final DelayedReleaser releaser;      // worker only
    private final Map<Channel, ChannelSender> senders;
    private final OpsServer ops;

    private ScaleOutNode(ScaleOutConfig config, Databases databases, JedisPool redis, KafkaNotificationQueue kafka,
                         RestServer rest, KafkaDispatcher dispatcher, KafkaDispatcher retrier,
                         KafkaNotificationQueue retryTopic, DelayedReleaser releaser,
                         Map<Channel, ChannelSender> senders, OpsServer ops) {
        this.retrier = retrier;
        this.retryTopic = retryTopic;
        this.config = config;
        this.databases = databases;
        this.redis = redis;
        this.kafka = kafka;
        this.rest = rest;
        this.dispatcher = dispatcher;
        this.releaser = releaser;
        this.senders = senders;
        this.ops = ops;
    }

    public static ScaleOutNode start(ScaleOutConfig cfg) {
        Clock clock = Clock.systemUTC();
        Metrics metrics = Metrics.global();

        Databases databases = Databases.open(new DbConfig(cfg.dbPrimaryUrl(), cfg.dbReplicaUrl(), cfg.dbUser(),
                cfg.dbPassword(), true, cfg.dbPoolSize(), cfg.readsOnReplica()));
        JedisPoolConfig poolConfig = new JedisPoolConfig();
        poolConfig.setMaxTotal(64);
        JedisPool redis = new JedisPool(poolConfig, cfg.redisHost(), cfg.redisPort(), 500);   // 500 ms timeout

        var repository = new PgNotificationRepository(databases.writer());
        var delayed = new PgDelayedStore(databases.writer());
        var kafka = new KafkaNotificationQueue(cfg.kafkaBootstrap(), cfg.kafkaTopic(), cfg.kafkaSendTimeout(),
                delayed, clock, metrics);

        RestServer rest = null;
        KafkaDispatcher dispatcher = null;
        KafkaDispatcher retrier = null;
        KafkaNotificationQueue retryTopic = null;
        DelayedReleaser releaser = null;
        Map<Channel, ChannelSender> senders = new EnumMap<>(Channel.class);

        if ("api".equals(cfg.mode())) {
            var service = new NotificationService(
                    new RedisIdempotencyStore(redis, cfg.idempotencyTtl()), repository, kafka, clock);
            rest = RestServer.start(cfg.restPort(), service, new JsonCodec());
        } else if ("worker".equals(cfg.mode())) {
            PreferenceStore pg = new PgPreferenceStore(databases.reader());
            PreferenceStore database = (userId, category, channel) -> {   // counts real database reads
                metrics.increment("preference_db_reads");
                return pg.isEnabled(userId, category, channel);
            };
            PreferenceStore preferences = cfg.cacheEnabled()
                    ? new CachedPreferenceStore(database, redis, cfg.cacheTtlSeconds(),
                            breaker("redis", metrics), metrics)
                    : database;
            var deadLetters = new DeadLetterQueue();
            for (Channel channel : Channel.values()) {
                var provider = new SimulatedProvider(cfg.providerLatency(), cfg.providerFailureRate(),
                        new java.util.Random());
                var channelBreaker = breaker("provider_" + channel.name().toLowerCase(Locale.ROOT), metrics);
                senders.put(channel, new ChannelSender(channel, provider, repository, DeliveryConfig.production(),
                        deadLetters, channelBreaker));
            }
            metrics.gauge("dead_letters", () -> deadLetters.snapshot().size());
            String retryName = cfg.kafkaTopic() + ".retry";
            retryTopic = new KafkaNotificationQueue(cfg.kafkaBootstrap(), retryName, cfg.kafkaSendTimeout(),
                    delayed, clock, metrics);
            dispatcher = new KafkaDispatcher(cfg.kafkaBootstrap(), cfg.kafkaTopic(), "dispatcher",
                    repository, preferences, senders, retryTopic, metrics, clock);
            retrier = new KafkaDispatcher(cfg.kafkaBootstrap(), retryName, "dispatcher-retry",
                    repository, preferences, senders, null, metrics, clock);
            retrier.requeueTo(retryTopic);
            dispatcher.start();
            retrier.start();
            releaser = new DelayedReleaser(delayed, kafka, metrics);
            releaser.start();
        } else {
            throw new IllegalArgumentException("APP_MODE must be api or worker, got " + cfg.mode());
        }

        metrics.gauge("cache_enabled", () -> cfg.cacheEnabled() ? 1 : 0);
        OpsServer ops = OpsServer.start(cfg.opsPort(), readiness(databases.writer(), redis), metrics);
        LOG.info(() -> "started APP_MODE=" + cfg.mode() + " (cache " + (cfg.cacheEnabled() ? "on" : "off") + ")");
        return new ScaleOutNode(cfg, databases, redis, kafka, rest, dispatcher, retrier, retryTopic, releaser, senders, ops);
    }

    private static CircuitBreaker breaker(String name, Metrics metrics) {
        CircuitBreaker breaker = CircuitBreaker.withDefaults(name);
        metrics.gauge("circuit_" + name + "_state", () -> breaker.state().name());
        metrics.gauge("circuit_" + name + "_rejected", breaker::rejectedCalls);
        metrics.gauge("circuit_" + name + "_opened", breaker::timesOpened);
        return breaker;
    }

    /** Ready = PostgreSQL and Redis answer within 1 s. Result cached for 2 s so probes stay cheap. */
    private static BooleanSupplier readiness(DataSource primary, JedisPool redis) {
        return new BooleanSupplier() {
            private volatile long checkedAt;
            private volatile boolean ready;

            @Override
            public boolean getAsBoolean() {
                long now = System.nanoTime();
                if (now - checkedAt > Duration.ofSeconds(2).toNanos()) {
                    ready = check();
                    checkedAt = now;
                }
                return ready;
            }

            private boolean check() {
                try (Connection c = primary.getConnection(); Jedis jedis = redis.getResource()) {
                    return c.isValid(1) && "PONG".equals(jedis.ping());
                } catch (Exception e) {
                    return false;
                }
            }
        };
    }

    /**
     * Graceful shutdown, called on SIGTERM (Kubernetes sends it before killing a pod: scale-in, rolling update):
     * 1. readiness -> 503, so the Service stops routing NEW requests here;
     * 2. wait drainSeconds for endpoints to update, let in-flight HTTP requests finish;
     * 3. worker: finish the current Kafka batch, commit offsets, leave the group (partitions move to other pods);
     * 4. flush the Kafka producer, close pools.
     */
    @Override
    public void close() {
        ops.markShuttingDown();
        if (rest != null) {
            sleep(Duration.ofSeconds(config.drainSeconds()));
            rest.closeGracefully(config.drainSeconds());
        }
        if (releaser != null) {
            releaser.close();
        }
        if (dispatcher != null) {
            dispatcher.close();
        }
        if (retrier != null) {
            retrier.close();
        }
        if (retryTopic != null) {
            retryTopic.close();
        }
        senders.values().forEach(ChannelSender::close);
        kafka.close();
        redis.close();
        databases.close();
        ops.close();
        LOG.info("stopped gracefully");
    }

    private static void sleep(Duration d) {
        try {
            Thread.sleep(d);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
