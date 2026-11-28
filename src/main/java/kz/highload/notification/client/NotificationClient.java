package kz.highload.notification.client;

import kz.highload.notification.domain.NotificationRequest;

/**
 * What an internal service (Order, Payment, Auth) uses to talk to the Notification Service.
 * Two implementations with identical timeout + retry + idempotency behaviour:
 * {@link RestNotificationClient} (chosen protocol) and {@link GrpcNotificationClient} (baseline for comparison).
 */
public interface NotificationClient extends AutoCloseable {

    /**
     * Sends with retries. Every attempt carries the same {@code idempotencyKey}, so a retry after
     * a lost response returns the original notification instead of creating a duplicate.
     *
     * @param idempotencyKey business-derived, e.g. "order-9812-delivered", stable across retries
     */
    SendResult send(String idempotencyKey, NotificationRequest request);

    NotificationSnapshot get(String notificationId);

    String protocolName();

    @Override
    void close();
}
