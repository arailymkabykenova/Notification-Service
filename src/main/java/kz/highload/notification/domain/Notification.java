package kz.highload.notification.domain;

import java.time.Instant;
import java.util.Collection;
import java.util.EnumMap;
import java.util.Map;

/**
 * Stored notification with an overall status and a status per channel.
 * Immutable: every change produces a new instance (safe to share between threads).
 */
public record Notification(
        String id,
        NotificationRequest request,
        NotificationStatus status,
        Map<Channel, NotificationStatus> deliveries,
        Instant createdAt) {

    public Notification {
        deliveries = Map.copyOf(deliveries);
    }

    public static Notification accepted(String id, NotificationRequest request, Instant now) {
        Map<Channel, NotificationStatus> deliveries = new EnumMap<>(Channel.class);
        request.channels().forEach(channel -> deliveries.put(channel, NotificationStatus.ACCEPTED));
        return new Notification(id, request, NotificationStatus.ACCEPTED, deliveries, now);
    }

    /**
     * ACCEPTED -> QUEUED. No-op in any other state: a fast dispatcher may already have
     * recorded channel results, and we must not overwrite them.
     */
    public Notification queued() {
        if (status != NotificationStatus.ACCEPTED) {
            return this;
        }
        Map<Channel, NotificationStatus> deliveries = new EnumMap<>(Channel.class);
        request.channels().forEach(channel -> deliveries.put(channel, NotificationStatus.QUEUED));
        return new Notification(id, request, NotificationStatus.QUEUED, deliveries, createdAt);
    }

    public Notification withDelivery(Channel channel, NotificationStatus channelStatus) {
        Map<Channel, NotificationStatus> updated = new EnumMap<>(Channel.class);
        updated.putAll(deliveries);
        updated.put(channel, channelStatus);
        return new Notification(id, request, overallStatus(updated.values()), updated, createdAt);
    }

    /**
     * Overall status once every channel is final: SENT if at least one channel was sent,
     * SKIPPED if all were skipped, otherwise FAILED. While a channel is in flight we stay QUEUED.
     */
    private NotificationStatus overallStatus(Collection<NotificationStatus> channelStatuses) {
        if (!channelStatuses.stream().allMatch(NotificationStatus::isFinal)) {
            return NotificationStatus.QUEUED;
        }
        if (channelStatuses.contains(NotificationStatus.SENT)) {
            return NotificationStatus.SENT;
        }
        if (channelStatuses.stream().allMatch(NotificationStatus.SKIPPED::equals)) {
            return NotificationStatus.SKIPPED;
        }
        return NotificationStatus.FAILED;
    }
}
