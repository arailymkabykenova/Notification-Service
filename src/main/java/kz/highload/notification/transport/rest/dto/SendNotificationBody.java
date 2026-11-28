package kz.highload.notification.transport.rest.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;
import java.util.Map;

/**
 * JSON body of POST /v1/notifications:
 * <pre>
 * { "user_id": "u-42", "category": "order_status", "template_id": "order_delivered",
 *   "params": {"order_id": "9812"}, "channels": ["push"], "priority": "high",
 *   "send_at": "2026-11-01T09:00:00Z" }
 * </pre>
 * Field names are explicit (@JsonProperty) so the wire contract cannot change by renaming Java code.
 * Enums are plain strings here; they are validated in {@link kz.highload.notification.transport.rest.RestMapper}.
 */
public record SendNotificationBody(
        @JsonProperty("user_id") String userId,
        @JsonProperty("category") String category,
        @JsonProperty("template_id") String templateId,
        @JsonProperty("params") Map<String, String> params,
        @JsonProperty("channels") List<String> channels,
        @JsonProperty("priority") String priority,
        @JsonProperty("send_at") String sendAt) {
}
