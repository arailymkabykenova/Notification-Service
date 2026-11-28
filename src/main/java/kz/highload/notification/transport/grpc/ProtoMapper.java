package kz.highload.notification.transport.grpc;

import com.google.protobuf.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import kz.highload.notification.core.ValidationException;
import kz.highload.notification.domain.AcceptResult;
import kz.highload.notification.domain.Channel;
import kz.highload.notification.domain.Notification;
import kz.highload.notification.domain.NotificationRequest;
import kz.highload.notification.domain.NotificationStatus;
import kz.highload.notification.domain.Priority;
import kz.highload.notification.grpc.v1.ChannelDelivery;
import kz.highload.notification.grpc.v1.NotificationView;
import kz.highload.notification.grpc.v1.SendNotificationRequest;
import kz.highload.notification.grpc.v1.SendNotificationResponse;
import kz.highload.notification.grpc.v1.Status;

/** Converts between generated protobuf messages and domain objects. Used by the gRPC server and client. */
public final class ProtoMapper {

    private ProtoMapper() {
    }

    public static NotificationRequest toDomain(SendNotificationRequest proto) {
        List<String> violations = new ArrayList<>();
        Set<Channel> channels = EnumSet.noneOf(Channel.class);
        for (kz.highload.notification.grpc.v1.Channel channel : proto.getChannelsList()) {
            switch (channel) {
                case CHANNEL_PUSH -> channels.add(Channel.PUSH);
                case CHANNEL_EMAIL -> channels.add(Channel.EMAIL);
                case CHANNEL_SMS -> channels.add(Channel.SMS);
                default -> violations.add("channels: unknown value " + channel);
            }
        }
        Priority priority = switch (proto.getPriority()) {
            case PRIORITY_HIGH -> Priority.HIGH;
            case PRIORITY_LOW -> Priority.LOW;
            default -> null; // proto3 has no "required": unset enum = 0 = UNSPECIFIED, reported by the validator
        };
        if (!violations.isEmpty()) {
            throw new ValidationException(violations);
        }
        Instant sendAt = proto.hasSendAt() ? toInstant(proto.getSendAt()) : null;
        return new NotificationRequest(
                proto.getUserId(), proto.getCategory(), proto.getTemplateId(),
                proto.getParamsMap(), channels, priority, sendAt);
    }

    public static SendNotificationRequest toProto(NotificationRequest request) {
        SendNotificationRequest.Builder builder = SendNotificationRequest.newBuilder()
                .setUserId(request.userId())
                .setCategory(request.category())
                .setTemplateId(request.templateId())
                .putAllParams(request.params())
                .setPriority(toProto(request.priority()));
        request.channels().stream().sorted().map(ProtoMapper::toProto).forEach(builder::addChannels);
        if (request.sendAt() != null) {
            builder.setSendAt(toTimestamp(request.sendAt()));
        }
        return builder.build();
    }

    public static SendNotificationResponse toProto(AcceptResult result) {
        return SendNotificationResponse.newBuilder()
                .setNotificationId(result.notificationId())
                .setStatus(toProto(result.status()))
                .setReplayed(result.replayed())
                .build();
    }

    public static NotificationView toProto(Notification notification) {
        NotificationView.Builder builder = NotificationView.newBuilder()
                .setNotificationId(notification.id())
                .setStatus(toProto(notification.status()));
        notification.deliveries().forEach((channel, status) -> builder.addDeliveries(
                ChannelDelivery.newBuilder().setChannel(toProto(channel)).setStatus(toProto(status))));
        return builder.build();
    }

    public static NotificationStatus toDomain(Status status) {
        return switch (status) {
            case STATUS_ACCEPTED -> NotificationStatus.ACCEPTED;
            case STATUS_QUEUED -> NotificationStatus.QUEUED;
            case STATUS_SENT -> NotificationStatus.SENT;
            case STATUS_DELIVERED -> NotificationStatus.DELIVERED;
            case STATUS_SKIPPED -> NotificationStatus.SKIPPED;
            case STATUS_FAILED -> NotificationStatus.FAILED;
            default -> throw new IllegalArgumentException("unknown status " + status);
        };
    }

    public static Channel toDomain(kz.highload.notification.grpc.v1.Channel channel) {
        return switch (channel) {
            case CHANNEL_PUSH -> Channel.PUSH;
            case CHANNEL_EMAIL -> Channel.EMAIL;
            case CHANNEL_SMS -> Channel.SMS;
            default -> throw new IllegalArgumentException("unknown channel " + channel);
        };
    }

    private static kz.highload.notification.grpc.v1.Channel toProto(Channel channel) {
        return switch (channel) {
            case PUSH -> kz.highload.notification.grpc.v1.Channel.CHANNEL_PUSH;
            case EMAIL -> kz.highload.notification.grpc.v1.Channel.CHANNEL_EMAIL;
            case SMS -> kz.highload.notification.grpc.v1.Channel.CHANNEL_SMS;
        };
    }

    private static kz.highload.notification.grpc.v1.Priority toProto(Priority priority) {
        if (priority == null) {
            return kz.highload.notification.grpc.v1.Priority.PRIORITY_UNSPECIFIED;
        }
        return switch (priority) {
            case HIGH -> kz.highload.notification.grpc.v1.Priority.PRIORITY_HIGH;
            case LOW -> kz.highload.notification.grpc.v1.Priority.PRIORITY_LOW;
        };
    }

    private static Status toProto(NotificationStatus status) {
        return switch (status) {
            case ACCEPTED -> Status.STATUS_ACCEPTED;
            case QUEUED -> Status.STATUS_QUEUED;
            case SENT -> Status.STATUS_SENT;
            case DELIVERED -> Status.STATUS_DELIVERED;
            case SKIPPED -> Status.STATUS_SKIPPED;
            case FAILED -> Status.STATUS_FAILED;
        };
    }

    private static Instant toInstant(Timestamp timestamp) {
        return Instant.ofEpochSecond(timestamp.getSeconds(), timestamp.getNanos());
    }

    private static Timestamp toTimestamp(Instant instant) {
        return Timestamp.newBuilder().setSeconds(instant.getEpochSecond()).setNanos(instant.getNano()).build();
    }
}
