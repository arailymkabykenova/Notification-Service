package kz.highload.notification.cache;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.util.Optional;
import kz.highload.notification.core.DependencyUnavailableException;
import kz.highload.notification.core.IdempotencyRecord;
import kz.highload.notification.core.IdempotencyStore;
import kz.highload.notification.storage.NotificationJson;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.params.SetParams;

/**
 * SIS #4: idempotency keys in Redis instead of a HashMap inside one JVM.
 *
 * <p>Why this is REQUIRED for scale-out: with 3 API pods behind a Kubernetes Service, a client's retry
 * (same Idempotency-Key) can land on a different pod. A per-pod HashMap would not know the key and
 * would create a second notification. All pods must share one view of the keys.
 *
 * <p>Atomicity: {@code SET key value NX EX ttl} = "set only if absent" in ONE Redis command, so two pods
 * racing on the same key cannot both win (the same guarantee {@code ConcurrentHashMap.compute} gave
 * inside one JVM).
 *
 * <p>Failure mode: if Redis is down we cannot tell a retry from a new request, so we refuse
 * (503 + Retry-After) rather than risk sending the notification twice. Correctness over availability.
 */
public final class RedisIdempotencyStore implements IdempotencyStore {

    /** Compare-and-delete in one step (Lua runs atomically inside Redis). */
    private static final String DELETE_IF_EQUAL =
            "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end";

    private final JedisPool redis;
    private final long ttlSeconds;

    public RedisIdempotencyStore(JedisPool redis, Duration ttl) {
        this.redis = redis;
        this.ttlSeconds = ttl.toSeconds();
    }

    @Override
    public Optional<IdempotencyRecord> putIfAbsent(String key, IdempotencyRecord candidate) {
        String redisKey = "idem:" + key;
        String value = encode(candidate);
        try (Jedis jedis = redis.getResource()) {
            String ok = jedis.set(redisKey, value, SetParams.setParams().nx().ex(ttlSeconds));
            if ("OK".equals(ok)) {
                return Optional.empty();                   // we won: this is a new request
            }
            String stored = jedis.get(redisKey);
            if (stored == null) {                          // expired between SET and GET: try once more
                return "OK".equals(jedis.set(redisKey, value, SetParams.setParams().nx().ex(ttlSeconds)))
                        ? Optional.empty()
                        : Optional.ofNullable(jedis.get(redisKey)).map(RedisIdempotencyStore::decode);
            }
            return Optional.of(decode(stored));
        } catch (RuntimeException e) {
            throw new DependencyUnavailableException("redis", e);
        }
    }

    @Override
    public void remove(String key, IdempotencyRecord expected) {
        try (Jedis jedis = redis.getResource()) {
            jedis.eval(DELETE_IF_EQUAL, 1, "idem:" + key, encode(expected));
        } catch (RuntimeException e) {
            throw new DependencyUnavailableException("redis", e);
        }
    }

    private static String encode(IdempotencyRecord record) {
        var node = NotificationJson.object();
        node.put("notification_id", record.notificationId());
        node.set("request", NotificationJson.requestNode(record.request()));
        return NotificationJson.write(node);
    }

    private static IdempotencyRecord decode(String json) {
        JsonNode node = NotificationJson.read(json);
        return new IdempotencyRecord(node.get("notification_id").asText(), NotificationJson.request(node.get("request")));
    }
}
