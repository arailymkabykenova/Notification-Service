package kz.highload.notification.core;

import kz.highload.notification.domain.NotificationRequest;

/**
 * What we remember per idempotency key: the id we handed out and the original request,
 * so a reused key with a DIFFERENT body can be detected and rejected.
 */
public record IdempotencyRecord(String notificationId, NotificationRequest request) {
}
