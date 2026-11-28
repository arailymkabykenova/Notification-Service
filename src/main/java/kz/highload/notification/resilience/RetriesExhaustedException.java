package kz.highload.notification.resilience;

/** Thrown when every attempt allowed by the {@link RetryPolicy} failed with a transient error. */
public class RetriesExhaustedException extends RuntimeException {

    private final int attempts;

    public RetriesExhaustedException(int attempts, Throwable lastFailure) {
        super("gave up after " + attempts + " attempt(s): " + lastFailure.getMessage(), lastFailure);
        this.attempts = attempts;
    }

    public int attempts() {
        return attempts;
    }
}
