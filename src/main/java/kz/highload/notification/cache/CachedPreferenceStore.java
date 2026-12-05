package kz.highload.notification.cache;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ThreadLocalRandom;
import kz.highload.notification.delivery.PreferenceStore;
import kz.highload.notification.domain.Channel;
import kz.highload.notification.ops.Metrics;
import kz.highload.notification.resilience.CircuitBreaker;
import kz.highload.notification.resilience.CircuitOpenException;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;

/**
 * SIS #4 cache: Redis in front of the PostgreSQL preference look-up (Q3 of SIS #3), as planned in
 * SIS #1 ("Redis: prefs + tokens cache; on miss: read replica").
 *
 * <p><b>Cache-aside</b> (lecture 5): read Redis; on a miss read the database and put the answer in Redis
 * with a TTL. The database stays the source of truth; Redis only remembers recent answers.
 *
 * <pre>
 *   isEnabled(u-42, promo, PUSH)
 *     1. GET pref:u-42:promo:PUSH            hit  -> answer, no database call
 *     2. miss -> PgPreferenceStore (SQL)      -> SETEX key ttl "1"/"0" -> answer
 * </pre>
 *
 * Three protections on top:
 * <ul>
 *   <li><b>Stampede protection (single-flight)</b>: when many threads miss the same key at once, only one
 *       of them queries the database; the others wait for its result ({@code inFlight}).</li>
 *   <li><b>TTL jitter</b>: TTL ± 10 %, so keys cached at the same moment do not all expire together.</li>
 *   <li><b>Circuit breaker on Redis</b>: if Redis is down or slow, the breaker opens and we go straight to
 *       the database (graceful degradation: slower, but correct). The cache never makes the service fail.</li>
 * </ul>
 *
 * Staleness: an opt-out made in the last {@code ttlSeconds} may be missed. That is the trade-off of a TTL
 * cache; a preferences API would also DEL the key on every change (write-invalidate).
 */
public final class CachedPreferenceStore implements PreferenceStore {

    private final PreferenceStore database;
    private final JedisPool redis;
    private final int ttlSeconds;
    private final CircuitBreaker breaker;
    private final Metrics metrics;
    private final ConcurrentMap<String, CompletableFuture<Boolean>> inFlight = new ConcurrentHashMap<>();

    public CachedPreferenceStore(PreferenceStore database, JedisPool redis, int ttlSeconds,
                                 CircuitBreaker breaker, Metrics metrics) {
        this.database = database;
        this.redis = redis;
        this.ttlSeconds = ttlSeconds;
        this.breaker = breaker;
        this.metrics = metrics;
    }

    @Override
    public boolean isEnabled(String userId, String category, Channel channel) {
        String key = "pref:" + userId + ':' + category + ':' + channel.name();
        Optional<String> cached = readCache(key);
        if (cached.isPresent()) {
            metrics.increment("cache_hits");
            return "1".equals(cached.get());
        }
        metrics.increment("cache_misses");
        return loadOnce(key, userId, category, channel);
    }

    /** Single-flight: the first thread loads, concurrent threads for the same key reuse its result. */
    private boolean loadOnce(String key, String userId, String category, Channel channel) {
        CompletableFuture<Boolean> mine = new CompletableFuture<>();
        CompletableFuture<Boolean> running = inFlight.putIfAbsent(key, mine);
        if (running != null) {
            metrics.increment("cache_coalesced_loads");
            return running.join();
        }
        try {
            boolean enabled = database.isEnabled(userId, category, channel);
            writeCache(key, enabled);
            mine.complete(enabled);
            return enabled;
        } catch (RuntimeException failure) {
            mine.completeExceptionally(failure);
            throw failure;
        } finally {
            inFlight.remove(key, mine);
        }
    }

    private Optional<String> readCache(String key) {
        try {
            return breaker.call(() -> {
                try (Jedis jedis = redis.getResource()) {
                    return Optional.ofNullable(jedis.get(key));
                }
            });
        } catch (CircuitOpenException open) {
            metrics.increment("cache_bypassed");          // Redis considered down: use the database
            return Optional.empty();
        } catch (RuntimeException redisDown) {
            metrics.increment("cache_errors");
            return Optional.empty();
        }
    }

    private void writeCache(String key, boolean enabled) {
        int jitter = Math.max(1, ttlSeconds / 10);
        int ttl = ttlSeconds - jitter + ThreadLocalRandom.current().nextInt(2 * jitter + 1);
        try {
            breaker.run(() -> {
                try (Jedis jedis = redis.getResource()) {
                    jedis.setex(key, ttl, enabled ? "1" : "0");
                }
            });
        } catch (RuntimeException ignored) {
            metrics.increment("cache_errors");             // not cached this time; next read is a miss again
        }
    }
}
