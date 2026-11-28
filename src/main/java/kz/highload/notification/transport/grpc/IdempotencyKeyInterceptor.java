package kz.highload.notification.transport.grpc;

import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;

/**
 * Copies the "idempotency-key" metadata header into the gRPC {@link Context},
 * so the service implementation can read it (interceptor = gRPC's version of a servlet filter).
 * Missing key is not rejected here: the shared validator reports it, same as for REST.
 */
final class IdempotencyKeyInterceptor implements ServerInterceptor {

    @Override
    public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
            ServerCall<ReqT, RespT> call, Metadata headers, ServerCallHandler<ReqT, RespT> next) {
        String key = headers.get(GrpcHeaders.IDEMPOTENCY_KEY);
        Context context = Context.current().withValue(GrpcHeaders.IDEMPOTENCY_KEY_CONTEXT, key);
        return Contexts.interceptCall(context, call, headers, next);
    }
}
