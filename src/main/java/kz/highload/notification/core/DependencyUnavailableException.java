package kz.highload.notification.core;

/**
 * A shared dependency (Redis, PostgreSQL, Kafka) cannot be used right now.
 * The REST layer answers 503 + Retry-After: the client may retry later with the same Idempotency-Key.
 */
public final class DependencyUnavailableException extends RuntimeException {

    public DependencyUnavailableException(String dependency, Throwable cause) {
        super(dependency + " unavailable: " + cause.getMessage(), cause);
    }
}
