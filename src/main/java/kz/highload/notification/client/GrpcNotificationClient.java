package kz.highload.notification.client;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.MetadataUtils;
import java.util.EnumMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import kz.highload.notification.domain.Channel;
import kz.highload.notification.domain.NotificationRequest;
import kz.highload.notification.domain.NotificationStatus;
import kz.highload.notification.grpc.v1.GetNotificationRequest;
import kz.highload.notification.grpc.v1.NotificationServiceGrpc;
import kz.highload.notification.grpc.v1.NotificationView;
import kz.highload.notification.grpc.v1.SendNotificationRequest;
import kz.highload.notification.grpc.v1.SendNotificationResponse;
import kz.highload.notification.resilience.RetryExecutor;
import kz.highload.notification.resilience.TransientFailureException;
import kz.highload.notification.transport.grpc.GrpcHeaders;
import kz.highload.notification.transport.grpc.ProtoMapper;

/**
 * gRPC client (one HTTP/2 connection, requests multiplexed as streams).
 *
 * <p>Timeouts: a per-attempt deadline. Retries: UNAVAILABLE, DEADLINE_EXCEEDED, RESOURCE_EXHAUSTED
 * are transient. gRPC's built-in retry is disabled ({@code disableRetry}) so both protocols run
 * through the same {@link RetryExecutor} and the comparison stays fair.
 */
public final class GrpcNotificationClient implements NotificationClient {

    private static final Set<Status.Code> TRANSIENT_CODES =
            Set.of(Status.Code.UNAVAILABLE, Status.Code.DEADLINE_EXCEEDED, Status.Code.RESOURCE_EXHAUSTED);
    private static final long SHUTDOWN_GRACE_SECONDS = 2;

    private final ManagedChannel channel;
    private final NotificationServiceGrpc.NotificationServiceBlockingStub stub;
    private final ClientConfig config;
    private final RetryExecutor retryExecutor;

    public GrpcNotificationClient(String host, int port, ClientConfig config) {
        this.channel = ManagedChannelBuilder.forAddress(host, port)
                .usePlaintext()
                .disableRetry()
                .build();
        this.stub = NotificationServiceGrpc.newBlockingStub(channel);
        this.config = config;
        this.retryExecutor = new RetryExecutor(config.retryPolicy());
    }

    @Override
    public SendResult send(String idempotencyKey, NotificationRequest request) {
        SendNotificationRequest proto = ProtoMapper.toProto(request);
        Metadata headers = new Metadata();
        headers.put(GrpcHeaders.IDEMPOTENCY_KEY, idempotencyKey);
        var stubWithKey = stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers));

        RetryExecutor.Attempted<SendNotificationResponse> outcome = retryExecutor.execute(() -> call(() ->
                stubWithKey.withDeadlineAfter(config.requestTimeout().toMillis(), TimeUnit.MILLISECONDS)
                        .sendNotification(proto)));
        SendNotificationResponse response = outcome.value();
        return new SendResult(response.getNotificationId(), ProtoMapper.toDomain(response.getStatus()),
                response.getReplayed(), outcome.attempts());
    }

    @Override
    public NotificationSnapshot get(String notificationId) {
        GetNotificationRequest request = GetNotificationRequest.newBuilder().setNotificationId(notificationId).build();
        NotificationView view = retryExecutor.execute(() -> call(() ->
                stub.withDeadlineAfter(config.requestTimeout().toMillis(), TimeUnit.MILLISECONDS)
                        .getNotification(request))).value();
        Map<Channel, NotificationStatus> deliveries = new EnumMap<>(Channel.class);
        view.getDeliveriesList().forEach(delivery -> deliveries.put(
                ProtoMapper.toDomain(delivery.getChannel()), ProtoMapper.toDomain(delivery.getStatus())));
        return new NotificationSnapshot(view.getNotificationId(), ProtoMapper.toDomain(view.getStatus()), deliveries);
    }

    @Override
    public String protocolName() {
        return "gRPC/protobuf (HTTP/2)";
    }

    @Override
    public void close() {
        channel.shutdown();
        try {
            channel.awaitTermination(SHUTDOWN_GRACE_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } finally {
            channel.shutdownNow();
        }
    }

    /** One attempt; translates gRPC status codes into transient / permanent errors. */
    private static <T> T call(Supplier<T> rpc) {
        try {
            return rpc.get();
        } catch (StatusRuntimeException error) {
            Status.Code code = error.getStatus().getCode();
            String description = String.valueOf(error.getStatus().getDescription());
            if (TRANSIENT_CODES.contains(code)) {
                throw new TransientFailureException("gRPC " + code + ": " + description, error);
            }
            throw new ApiException(code.name(), description);
        }
    }
}
