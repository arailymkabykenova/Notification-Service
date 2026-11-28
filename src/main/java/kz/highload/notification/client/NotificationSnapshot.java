package kz.highload.notification.client;

import java.util.Map;
import kz.highload.notification.domain.Channel;
import kz.highload.notification.domain.NotificationStatus;

/** Client-side view of GET /v1/notifications/{id}. */
public record NotificationSnapshot(
        String notificationId,
        NotificationStatus status,
        Map<Channel, NotificationStatus> deliveries) {

    public NotificationSnapshot {
        deliveries = Map.copyOf(deliveries);
    }
}
