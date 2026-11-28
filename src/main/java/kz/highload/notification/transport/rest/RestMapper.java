package kz.highload.notification.transport.rest;

import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import kz.highload.notification.core.ValidationException;
import kz.highload.notification.domain.AcceptResult;
import kz.highload.notification.domain.Channel;
import kz.highload.notification.domain.Notification;
import kz.highload.notification.domain.NotificationRequest;
import kz.highload.notification.domain.Priority;
import kz.highload.notification.transport.rest.dto.AcceptedBody;
import kz.highload.notification.transport.rest.dto.NotificationBody;
import kz.highload.notification.transport.rest.dto.SendNotificationBody;

/** Converts between JSON DTOs and domain objects. Used by the REST server and the REST client. */
public final class RestMapper {

    private RestMapper() {
    }

    public static NotificationRequest toDomain(SendNotificationBody body) {
        if (body == null) {
            throw new ValidationException(List.of("request body is required"));
        }
        List<String> violations = new ArrayList<>();
        Set<Channel> channels = parseChannels(body.channels(), violations);
        Priority priority = parseEnum(Priority.class, body.priority(), "priority", violations);
        Instant sendAt = parseInstant(body.sendAt(), violations);
        if (body.params() != null && body.params().containsValue(null)) {
            violations.add("params values must not be null");
        }
        if (!violations.isEmpty()) {
            throw new ValidationException(violations);
        }
        return new NotificationRequest(
                body.userId(), body.category(), body.templateId(), body.params(), channels, priority, sendAt);
    }

    public static SendNotificationBody toBody(NotificationRequest request) {
        List<String> channels = request.channels().stream().sorted().map(RestMapper::wireName).toList();
        return new SendNotificationBody(
                request.userId(),
                request.category(),
                request.templateId(),
                request.params(),
                channels,
                request.priority() == null ? null : wireName(request.priority()),
                request.sendAt() == null ? null : request.sendAt().toString());
    }

    public static AcceptedBody toBody(AcceptResult result) {
        return new AcceptedBody(result.notificationId(), result.status().name(), result.replayed());
    }

    public static NotificationBody toBody(Notification notification) {
        Map<String, String> deliveries = new TreeMap<>();
        notification.deliveries().forEach((channel, status) -> deliveries.put(wireName(channel), status.name()));
        return new NotificationBody(notification.id(), notification.status().name(), deliveries);
    }

    /** Lower-case enum names on the wire, as in SIS #1: "push", "high". */
    static String wireName(Enum<?> value) {
        return value.name().toLowerCase(Locale.ROOT);
    }

    private static Set<Channel> parseChannels(List<String> raw, List<String> violations) {
        Set<Channel> channels = EnumSet.noneOf(Channel.class);
        if (raw == null) {
            return channels;
        }
        for (String name : raw) {
            Channel channel = parseEnum(Channel.class, name, "channels", violations);
            if (channel != null) {
                channels.add(channel);
            }
        }
        return channels;
    }

    private static <E extends Enum<E>> E parseEnum(Class<E> type, String raw, String field, List<String> violations) {
        if (raw == null) {
            return null;
        }
        try {
            return Enum.valueOf(type, raw.toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException unknown) {
            violations.add(field + ": unknown value '" + raw + "'");
            return null;
        }
    }

    private static Instant parseInstant(String raw, List<String> violations) {
        if (raw == null) {
            return null;
        }
        try {
            return Instant.parse(raw);
        } catch (DateTimeParseException invalid) {
            violations.add("send_at must be ISO-8601 UTC, e.g. 2026-11-01T09:00:00Z");
            return null;
        }
    }
}
