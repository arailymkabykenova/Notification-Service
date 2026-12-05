package kz.highload.notification.resilience;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.function.Supplier;

/**
 * SIS #4 circuit breaker: stop calling a dependency that is failing, give it time to recover,
 * then let a few trial calls through.
 *
 * <pre>
 *   CLOSED ──(≥ failureRate of the last N calls failed)──▶ OPEN
 *   OPEN   ──(openDuration passed)──────────────────────▶ HALF_OPEN
 *   HALF_OPEN ──(trial call succeeds)──▶ CLOSED     ──(trial call fails)──▶ OPEN
 * </pre>
 *
 * Why: without it, every request to a dead provider waits for the full timeout and retries
 * (SIS #2: 2 s × up to 5 attempts). Threads pile up, latency of EVERYTHING grows, and the retries
 * add load to a dependency that is already down. With the breaker OPEN a call fails in microseconds
 * ("fail fast") and the caller can degrade gracefully (fallback, DLQ, 503).
 *
 * Counting window: the outcome of the last {@code windowSize} calls (ring buffer), so one old burst
 * of errors does not keep the breaker open forever. Thread-safe via {@code synchronized}: the
 * critical sections are a few field updates, far cheaper than the calls they protect.
 */
public final class CircuitBreaker {

    public enum State { CLOSED, OPEN, HALF_OPEN }

    private final String name;
    private final int windowSize;
    private final int minimumCalls;
    private final double failureRateThreshold;
    private final Duration openDuration;
    private final Clock clock;

    private final boolean[] outcomes;   // true = failure
    private int index;
    private int recorded;
    private int failures;
    private State state = State.CLOSED;
    private Instant openedAt = Instant.MIN;
    private boolean trialInFlight;
    private long rejected;
    private long opened;

    public CircuitBreaker(String name, int windowSize, int minimumCalls, double failureRateThreshold,
                          Duration openDuration, Clock clock) {
        this.name = name;
        this.windowSize = windowSize;
        this.minimumCalls = minimumCalls;
        this.failureRateThreshold = failureRateThreshold;
        this.openDuration = openDuration;
        this.clock = clock;
        this.outcomes = new boolean[windowSize];
    }

    /** Defaults used in SIS #4: 50 % of the last 20 calls (at least 10) failed -> open for 5 s. */
    public static CircuitBreaker withDefaults(String name) {
        return new CircuitBreaker(name, 20, 10, 0.5, Duration.ofSeconds(5), Clock.systemUTC());
    }

    public <T> T call(Supplier<T> action) {
        acquirePermission();
        try {
            T result = action.get();
            onSuccess();
            return result;
        } catch (RuntimeException failure) {
            onFailure();
            throw failure;
        }
    }

    public void run(Runnable action) {
        call(() -> {
            action.run();
            return null;
        });
    }

    private synchronized void acquirePermission() {
        if (state == State.OPEN) {
            if (clock.instant().isBefore(openedAt.plus(openDuration))) {
                rejected++;
                throw new CircuitOpenException(name);
            }
            state = State.HALF_OPEN;          // time is up: allow ONE trial call
            trialInFlight = false;
        }
        if (state == State.HALF_OPEN) {
            if (trialInFlight) {
                rejected++;
                throw new CircuitOpenException(name);
            }
            trialInFlight = true;
        }
    }

    private synchronized void onSuccess() {
        if (state == State.HALF_OPEN) {
            reset(State.CLOSED);              // the dependency is back
            return;
        }
        record(false);
    }

    private synchronized void onFailure() {
        if (state == State.HALF_OPEN) {
            open();                           // still broken: wait another openDuration
            return;
        }
        record(true);
        if (recorded >= minimumCalls && (double) failures / recorded >= failureRateThreshold) {
            open();
        }
    }

    private void record(boolean failure) {
        if (recorded == windowSize && outcomes[index]) {
            failures--;                       // the oldest outcome leaves the window
        }
        outcomes[index] = failure;
        if (failure) {
            failures++;
        }
        index = (index + 1) % windowSize;
        recorded = Math.min(recorded + 1, windowSize);
    }

    private void open() {
        reset(State.OPEN);
        openedAt = clock.instant();
        opened++;
    }

    private void reset(State newState) {
        state = newState;
        index = 0;
        recorded = 0;
        failures = 0;
        trialInFlight = false;
        java.util.Arrays.fill(outcomes, false);
    }

    public synchronized State state() {
        if (state == State.OPEN && !clock.instant().isBefore(openedAt.plus(openDuration))) {
            return State.HALF_OPEN;           // would let a trial call through now
        }
        return state;
    }

    public synchronized long rejectedCalls() {
        return rejected;
    }

    public synchronized long timesOpened() {
        return opened;
    }

    public String name() {
        return name;
    }
}
