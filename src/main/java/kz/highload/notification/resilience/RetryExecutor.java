package kz.highload.notification.resilience;

import java.time.Duration;
import java.util.function.Supplier;
import java.util.random.RandomGenerator;

/**
 * Runs an action, retrying only {@link TransientFailureException}s according to a {@link RetryPolicy}.
 *
 * <p>Retrying a POST is only safe because every attempt carries the SAME idempotency key:
 * if attempt 1 actually reached the server but the response was lost, attempt 2 is
 * recognised as a replay and no second notification is created.
 */
public final class RetryExecutor {

    private final RetryPolicy policy;
    private final Sleeper sleeper;
    private final RandomGenerator random;

    public RetryExecutor(RetryPolicy policy) {
        this(policy, Sleeper.REAL, RandomGenerator.getDefault());
    }

    public RetryExecutor(RetryPolicy policy, Sleeper sleeper, RandomGenerator random) {
        this.policy = policy;
        this.sleeper = sleeper;
        this.random = random;
    }

    public <T> Attempted<T> execute(Supplier<T> action) {
        TransientFailureException lastFailure = null;
        for (int attempt = 1; attempt <= policy.maxAttempts(); attempt++) {
            try {
                return new Attempted<>(action.get(), attempt);
            } catch (TransientFailureException failure) {
                lastFailure = failure;
                if (attempt < policy.maxAttempts()) {
                    pause(delayAfter(attempt, failure), attempt, failure);
                }
            }
        }
        throw new RetriesExhaustedException(policy.maxAttempts(), lastFailure);
    }

    /** Jittered backoff, but never shorter than the server's Retry-After hint. */
    private Duration delayAfter(int failedAttempt, TransientFailureException failure) {
        Duration backoff = policy.backoff(failedAttempt, random);
        Duration serverHint = failure.retryAfter().orElse(Duration.ZERO);
        return backoff.compareTo(serverHint) >= 0 ? backoff : serverHint;
    }

    /** If the thread is interrupted (shutdown) we stop retrying and report the attempts made so far. */
    private void pause(Duration delay, int attemptsSoFar, TransientFailureException failure) {
        try {
            sleeper.sleep(delay);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new RetriesExhaustedException(attemptsSoFar, failure);
        }
    }

    /** Result plus how many attempts it took (useful for tests and metrics). */
    public record Attempted<T>(T value, int attempts) {
    }
}
