package kz.highload.notification.domain;

/**
 * Answer to "send notification": the id, its current status and whether this
 * was a replay of an earlier request with the same idempotency key.
 */
public record AcceptResult(String notificationId, NotificationStatus status, boolean replayed) {
}
