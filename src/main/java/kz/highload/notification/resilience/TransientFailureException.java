package kz.highload.notification.resilience;

import java.time.Duration;
import java.util.Optional;

/**
 * A failure that may succeed if repeated: timeout, connection refused, HTTP 503/429,
 * gRPC UNAVAILABLE/DEADLINE_EXCEEDED. Only these are retried; everything else
 * (validation error, conflict) is permanent and retrying would just repeat the error.
 */
public class TransientFailureException extends RuntimeException {

    private final transient Duration retryAfter;

    public TransientFailureException(String message) {
        this(message, null, null);
    }

    public TransientFailureException(String message, Throwable cause) {
        this(message, null, cause);
    }

    /** @param retryAfter server hint (Retry-After header); the client waits at least this long */
    public TransientFailureException(String message, Duration retryAfter, Throwable cause) {
        super(message, cause);
        this.retryAfter = retryAfter;
    }

    public Optional<Duration> retryAfter() {
        return Optional.ofNullable(retryAfter);
    }
}
