package kz.highload.notification.core;

import java.util.Optional;

/**
 * Remembers which idempotency keys were already processed.
 * Production: Redis {@code SET idem:{key} <record> NX EX 86400}. Here: {@link InMemoryIdempotencyStore}.
 */
public interface IdempotencyStore {

    /**
     * Atomically stores {@code candidate} if the key is free.
     *
     * @return empty if the candidate was stored (first request),
     *         otherwise the record stored by an earlier request with this key
     */
    Optional<IdempotencyRecord> putIfAbsent(String key, IdempotencyRecord candidate);

    /** Frees the key, but only if it still holds {@code expected} (used to roll back a failed accept). */
    void remove(String key, IdempotencyRecord expected);
}
