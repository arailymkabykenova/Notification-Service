package kz.highload.notification.core;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import kz.highload.notification.domain.NotificationRequest;

/** Business validation shared by both protocols. Collects all problems instead of failing on the first. */
public final class RequestValidator {

    static final int MAX_KEY_LENGTH = 255;
    static final int MAX_PARAMS = 20;
    static final Duration MAX_SCHEDULE_AHEAD = Duration.ofDays(30);

    public void validate(String idempotencyKey, NotificationRequest request, Instant now) {
        List<String> violations = new ArrayList<>();
        if (isBlank(idempotencyKey)) {
            violations.add("Idempotency-Key is required");
        } else if (idempotencyKey.length() > MAX_KEY_LENGTH) {
            violations.add("Idempotency-Key must be at most " + MAX_KEY_LENGTH + " characters");
        }
        requireText(request.userId(), "user_id", violations);
        requireText(request.category(), "category", violations);
        requireText(request.templateId(), "template_id", violations);
        if (request.channels().isEmpty()) {
            violations.add("channels must contain at least one channel");
        }
        if (request.priority() == null) {
            violations.add("priority is required");
        }
        if (request.params().size() > MAX_PARAMS) {
            violations.add("params must have at most " + MAX_PARAMS + " entries");
        }
        if (request.sendAt() != null && request.sendAt().isAfter(now.plus(MAX_SCHEDULE_AHEAD))) {
            violations.add("send_at must be within " + MAX_SCHEDULE_AHEAD.toDays() + " days");
        }
        if (!violations.isEmpty()) {
            throw new ValidationException(violations);
        }
    }

    private static void requireText(String value, String field, List<String> violations) {
        if (isBlank(value)) {
            violations.add(field + " is required");
        }
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
