package kz.highload.notification.storage;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Instant;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import kz.highload.notification.domain.Channel;
import kz.highload.notification.domain.NotificationRequest;
import kz.highload.notification.domain.NotificationStatus;
import kz.highload.notification.domain.Priority;

/**
 * JSON form of the domain records for the shared stores of SIS #4 (Redis values, PostgreSQL jsonb).
 * Written by hand on purpose: the stored format stays stable even if the Java records change,
 * and an {@link Instant} is kept as its exact ISO-8601 string so a decoded request {@code equals}
 * the original (the idempotency replay check compares requests).
 */
public final class NotificationJson {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private NotificationJson() {
    }

    public static String request(NotificationRequest r) {
        return write(requestNode(r));
    }

    public static ObjectNode requestNode(NotificationRequest r) {
        ObjectNode node = MAPPER.createObjectNode();
        node.put("user_id", r.userId());
        node.put("category", r.category());
        node.put("template_id", r.templateId());
        ObjectNode params = node.putObject("params");
        new java.util.TreeMap<>(r.params()).forEach(params::put);   // sorted: same request -> same bytes
        var channels = node.putArray("channels");
        r.channels().stream().sorted().forEach(c -> channels.add(c.name()));
        node.put("priority", r.priority() == null ? null : r.priority().name());
        node.put("send_at", r.sendAt() == null ? null : r.sendAt().toString());
        return node;
    }

    public static NotificationRequest request(String json) {
        return request(read(json));
    }

    public static NotificationRequest request(JsonNode node) {
        Map<String, String> params = new LinkedHashMap<>();
        node.path("params").fields().forEachRemaining(e -> params.put(e.getKey(), e.getValue().asText()));
        Set<Channel> channels = EnumSet.noneOf(Channel.class);
        node.path("channels").forEach(c -> channels.add(Channel.valueOf(c.asText())));
        String priority = textOrNull(node, "priority");
        String sendAt = textOrNull(node, "send_at");
        return new NotificationRequest(
                textOrNull(node, "user_id"),
                textOrNull(node, "category"),
                textOrNull(node, "template_id"),
                params,
                channels,
                priority == null ? null : Priority.valueOf(priority),
                sendAt == null ? null : Instant.parse(sendAt));
    }

    public static String deliveries(Map<Channel, NotificationStatus> deliveries) {
        ObjectNode node = MAPPER.createObjectNode();
        deliveries.forEach((channel, status) -> node.put(channel.name(), status.name()));
        return write(node);
    }

    public static Map<Channel, NotificationStatus> deliveries(String json) {
        Map<Channel, NotificationStatus> result = new EnumMap<>(Channel.class);
        read(json).fields().forEachRemaining(e ->
                result.put(Channel.valueOf(e.getKey()), NotificationStatus.valueOf(e.getValue().asText())));
        return result;
    }

    public static JsonNode read(String json) {
        try {
            return MAPPER.readTree(json);
        } catch (Exception e) {
            throw new IllegalArgumentException("bad stored JSON: " + json, e);
        }
    }

    public static ObjectNode object() {
        return MAPPER.createObjectNode();
    }

    public static String write(JsonNode node) {
        try {
            return MAPPER.writeValueAsString(node);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static String textOrNull(JsonNode node, String field) {
        JsonNode value = node.get(field);
        return value == null || value.isNull() ? null : value.asText();
    }
}
