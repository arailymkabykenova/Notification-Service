package kz.highload.notification.delivery;

import kz.highload.notification.domain.Channel;

/** Rendered message handed to a provider. */
public record DeliveryMessage(String notificationId, String userId, Channel channel, String body) {
}
