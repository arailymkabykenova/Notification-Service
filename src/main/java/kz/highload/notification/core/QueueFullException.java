package kz.highload.notification.core;

/**
 * Back-pressure: the queue cannot take more work right now. Transient:
 * REST 503 + Retry-After / gRPC UNAVAILABLE, the client retries with the same key.
 */
public class QueueFullException extends RuntimeException {

    public QueueFullException() {
        super("notification queue is full, retry later");
    }
}
