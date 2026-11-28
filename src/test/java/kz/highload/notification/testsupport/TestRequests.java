package kz.highload.notification.testsupport;

import java.util.Map;
import java.util.Set;
import kz.highload.notification.domain.Channel;
import kz.highload.notification.domain.NotificationRequest;
import kz.highload.notification.domain.Priority;

public final class TestRequests {

    private TestRequests() {
    }

    public static NotificationRequest orderDelivered(String userId) {
        return new NotificationRequest(userId, "order_status", "order_delivered",
                Map.of("order_id", "9812"), Set.of(Channel.PUSH), Priority.HIGH, null);
    }

    public static NotificationRequest promo(String userId, Set<Channel> channels) {
        return new NotificationRequest(userId, "promo", "black_friday",
                Map.of("discount", "30%"), channels, Priority.LOW, null);
    }
}
