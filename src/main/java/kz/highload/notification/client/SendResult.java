package kz.highload.notification.client;

import kz.highload.notification.domain.NotificationStatus;

/**
 * @param replayed true if the server had already seen this idempotency key
 * @param attempts how many attempts the client needed (1 = no retry)
 */
public record SendResult(String notificationId, NotificationStatus status, boolean replayed, int attempts) {
}
