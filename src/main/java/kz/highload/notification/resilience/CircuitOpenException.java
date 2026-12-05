package kz.highload.notification.resilience;

/** Thrown instead of calling a dependency whose circuit breaker is OPEN (fail fast). */
public final class CircuitOpenException extends RuntimeException {

    public CircuitOpenException(String name) {
        super("circuit '" + name + "' is open");
    }
}
