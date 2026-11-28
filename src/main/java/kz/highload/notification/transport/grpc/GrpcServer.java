package kz.highload.notification.transport.grpc;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.ServerInterceptors;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import kz.highload.notification.core.NotificationService;

/**
 * gRPC (protobuf over HTTP/2, plaintext h2c) - the COMPARISON protocol for SIS #2.
 * Same business logic, same thread model (virtual threads) as {@link
 * kz.highload.notification.transport.rest.RestServer}, so the benchmark compares protocols, not code.
 */
public final class GrpcServer implements AutoCloseable {

    private static final long SHUTDOWN_GRACE_SECONDS = 2;

    private final Server server;
    private final ExecutorService executor;

    private GrpcServer(Server server, ExecutorService executor) {
        this.server = server;
        this.executor = executor;
    }

    /** @param port 0 = pick a free port (tests, benchmark) */
    public static GrpcServer start(int port, NotificationService service) {
        ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
        Server server = ServerBuilder.forPort(port)
                .addService(ServerInterceptors.intercept(new NotificationGrpcService(service),
                        new IdempotencyKeyInterceptor()))
                .executor(executor)
                .build();
        try {
            server.start();
        } catch (IOException e) {
            executor.shutdownNow();
            throw new UncheckedIOException("cannot start gRPC server on port " + port, e);
        }
        return new GrpcServer(server, executor);
    }

    public int port() {
        return server.getPort();
    }

    @Override
    public void close() {
        server.shutdown();
        try {
            server.awaitTermination(SHUTDOWN_GRACE_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } finally {
            server.shutdownNow();
            executor.shutdownNow();
        }
    }
}
