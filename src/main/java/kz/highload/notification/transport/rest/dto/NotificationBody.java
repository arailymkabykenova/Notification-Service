package kz.highload.notification.transport.rest.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.Map;

/** GET /v1/notifications/{id}: {"notification_id": "...", "status": "SENT", "deliveries": {"push": "SENT"}}. */
public record NotificationBody(
        @JsonProperty("notification_id") String notificationId,
        @JsonProperty("status") String status,
        @JsonProperty("deliveries") Map<String, String> deliveries) {
}
