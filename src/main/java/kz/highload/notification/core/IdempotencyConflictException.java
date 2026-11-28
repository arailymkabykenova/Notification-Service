package kz.highload.notification.core;

/**
 * The same idempotency key was reused with a different body - a client bug.
 * REST 409 Conflict / gRPC ALREADY_EXISTS.
 */
public class IdempotencyConflictException extends RuntimeException {

    public IdempotencyConflictException(String key) {
        super("idempotency key '" + key + "' was already used with a different request body");
    }
}
