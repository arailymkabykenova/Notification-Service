package kz.highload.notification.domain;

import java.time.Instant;
import java.util.Map;
import java.util.Set;

/**
 * Transport-independent command "send this notification".
 * REST (JSON) and gRPC (protobuf) are both mapped into this record,
 * so the business logic does not know which protocol was used.
 *
 * @param sendAt optional; {@code null} means "send now"
 */
public record NotificationRequest(
        String userId,
        String category,
        String templateId,
        Map<String, String> params,
        Set<Channel> channels,
        Priority priority,
        Instant sendAt) {

    public NotificationRequest {
        params = params == null ? Map.of() : Map.copyOf(params);
        channels = channels == null ? Set.of() : Set.copyOf(channels);
    }

    public boolean isScheduledAfter(Instant now) {
        return sendAt != null && sendAt.isAfter(now);
    }
}
