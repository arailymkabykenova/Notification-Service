package kz.highload.notification.transport.grpc;

import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import kz.highload.notification.core.IdempotencyConflictException;
import kz.highload.notification.core.NotificationNotFoundException;
import kz.highload.notification.core.NotificationService;
import kz.highload.notification.core.QueueFullException;
import kz.highload.notification.core.ValidationException;
import kz.highload.notification.grpc.v1.GetNotificationRequest;
import kz.highload.notification.grpc.v1.NotificationServiceGrpc;
import kz.highload.notification.grpc.v1.NotificationView;
import kz.highload.notification.grpc.v1.SendNotificationRequest;
import kz.highload.notification.grpc.v1.SendNotificationResponse;

/**
 * gRPC adapter over the same {@link NotificationService} the REST handler uses.
 * Error mapping mirrors REST: 400 -> INVALID_ARGUMENT, 409 -> ALREADY_EXISTS,
 * 503 -> UNAVAILABLE (retryable), 404 -> NOT_FOUND.
 */
final class NotificationGrpcService extends NotificationServiceGrpc.NotificationServiceImplBase {

    private final NotificationService service;

    NotificationGrpcService(NotificationService service) {
        this.service = service;
    }

    @Override
    public void sendNotification(SendNotificationRequest request, StreamObserver<SendNotificationResponse> response) {
        String idempotencyKey = GrpcHeaders.IDEMPOTENCY_KEY_CONTEXT.get();
        try {
            var result = service.accept(idempotencyKey, ProtoMapper.toDomain(request));
            response.onNext(ProtoMapper.toProto(result));
            response.onCompleted();
        } catch (ValidationException invalid) {
            response.onError(Status.INVALID_ARGUMENT.withDescription(invalid.getMessage()).asRuntimeException());
        } catch (IdempotencyConflictException conflict) {
            response.onError(Status.ALREADY_EXISTS.withDescription(conflict.getMessage()).asRuntimeException());
        } catch (QueueFullException overloaded) {
            response.onError(Status.UNAVAILABLE.withDescription(overloaded.getMessage()).asRuntimeException());
        }
    }

    @Override
    public void getNotification(GetNotificationRequest request, StreamObserver<NotificationView> response) {
        try {
            response.onNext(ProtoMapper.toProto(service.get(request.getNotificationId())));
            response.onCompleted();
        } catch (NotificationNotFoundException missing) {
            response.onError(Status.NOT_FOUND.withDescription(missing.getMessage()).asRuntimeException());
        }
    }
}
