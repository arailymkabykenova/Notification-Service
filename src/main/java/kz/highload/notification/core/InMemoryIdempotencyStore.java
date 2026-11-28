package kz.highload.notification.core;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Mock of the Redis idempotency keys from SIS #1 ({@code idem:{key}}, TTL 24 h).
 * {@link ConcurrentMap#compute} gives the same atomic "set if not exists" guarantee as Redis SET NX:
 * two concurrent requests with one key can never both win.
 */
public final class InMemoryIdempotencyStore implements IdempotencyStore {

    private final ConcurrentMap<String, Entry> entries = new ConcurrentHashMap<>();
    private final Duration ttl;
    private final Clock clock;

    public InMemoryIdempotencyStore(Duration ttl, Clock clock) {
        this.ttl = ttl;
        this.clock = clock;
    }

    @Override
    public Optional<IdempotencyRecord> putIfAbsent(String key, IdempotencyRecord candidate) {
        Instant now = clock.instant();
        Entry stored = entries.compute(key, (ignored, existing) ->
                existing == null || existing.isExpiredAt(now) ? new Entry(candidate, now.plus(ttl)) : existing);
        // reference comparison on purpose: "is the stored record the one WE just tried to put?"
        boolean weWon = stored.record() == candidate;
        return weWon ? Optional.empty() : Optional.of(stored.record());
    }

    @Override
    public void remove(String key, IdempotencyRecord expected) {
        entries.computeIfPresent(key, (ignored, existing) -> existing.record() == expected ? null : existing);
    }

    private record Entry(IdempotencyRecord record, Instant expiresAt) {

        boolean isExpiredAt(Instant now) {
            return !now.isBefore(expiresAt);
        }
    }
}
