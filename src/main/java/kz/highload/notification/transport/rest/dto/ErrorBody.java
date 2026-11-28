package kz.highload.notification.transport.rest.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;

/** Uniform error body: {"error": "validation_failed", "message": "...", "details": [...]}. */
public record ErrorBody(
        @JsonProperty("error") String error,
        @JsonProperty("message") String message,
        @JsonProperty("details") List<String> details) {
}
