package kz.highload.notification.transport.grpc;

import io.grpc.Context;
import io.grpc.Metadata;

/**
 * gRPC equivalent of the Idempotency-Key HTTP header. gRPC metadata IS HTTP/2 headers,
 * so the key travels outside the protobuf body, exactly like in REST.
 */
public final class GrpcHeaders {

    public static final Metadata.Key<String> IDEMPOTENCY_KEY =
            Metadata.Key.of("idempotency-key", Metadata.ASCII_STRING_MARSHALLER);

    /** Where the server interceptor puts the key for the service method to read. */
    static final Context.Key<String> IDEMPOTENCY_KEY_CONTEXT = Context.key("idempotency-key");

    private GrpcHeaders() {
    }
}
