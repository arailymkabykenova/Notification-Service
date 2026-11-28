package kz.highload.notification.transport.rest.dto;

import com.fasterxml.jackson.annotation.JsonProperty;

/** 202 Accepted body: {"notification_id": "...", "status": "QUEUED", "replayed": false}. */
public record AcceptedBody(
        @JsonProperty("notification_id") String notificationId,
        @JsonProperty("status") String status,
        @JsonProperty("replayed") boolean replayed) {
}
