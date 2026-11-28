package kz.highload.notification.resilience;

import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Bounds how long we wait for a slow dependency (an external push/SMS provider).
 *
 * <p>Without a timeout a hanging provider keeps threads busy forever (Little's law:
 * in-flight = rate x latency, so latency growth means unbounded in-flight work).
 * On timeout the call is interrupted and a {@link TransientFailureException} is thrown,
 * so the {@link RetryExecutor} can try again.
 */
public final class TimeLimiter implements AutoCloseable {

    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private final Duration timeout;

    public TimeLimiter(Duration timeout) {
        this.timeout = timeout;
    }

    public void run(Runnable action) {
        Future<?> future = executor.submit(action);
        try {
            future.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException timedOut) {
            future.cancel(true);
            throw new TransientFailureException("no answer within " + timeout.toMillis() + " ms", timedOut);
        } catch (ExecutionException failed) {
            throw asRuntime(failed.getCause());
        } catch (InterruptedException interrupted) {
            future.cancel(true);
            Thread.currentThread().interrupt();
            throw new TransientFailureException("interrupted while waiting", interrupted);
        }
    }

    private static RuntimeException asRuntime(Throwable cause) {
        return cause instanceof RuntimeException runtime ? runtime : new IllegalStateException(cause);
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }
}
