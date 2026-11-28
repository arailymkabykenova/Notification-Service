package kz.highload.notification.core;

/** REST 404 / gRPC NOT_FOUND. */
public class NotificationNotFoundException extends RuntimeException {

    public NotificationNotFoundException(String id) {
        super("notification '" + id + "' not found");
    }
}
