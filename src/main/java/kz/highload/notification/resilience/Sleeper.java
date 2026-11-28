package kz.highload.notification.resilience;

import java.time.Duration;

/** Abstraction over Thread.sleep so tests can verify backoff without really waiting. */
@FunctionalInterface
public interface Sleeper {

    Sleeper REAL = duration -> Thread.sleep(duration);

    void sleep(Duration duration) throws InterruptedException;
}
