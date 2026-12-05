package kz.highload.notification.transport.rest;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import kz.highload.notification.core.NotificationService;

public final class RestServer implements AutoCloseable {

    private static final int BACKLOG = 1_024;

    static {
        System.setProperty("sun.net.httpserver.nodelay", "true");
    }

    private final HttpServer server;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();

    private RestServer(HttpServer server) {
        this.server = server;
    }

    /** @param port 0 = pick a free port (tests, benchmark) */
    public static RestServer start(int port, NotificationService service, JsonCodec json) {
        try {
            HttpServer httpServer = HttpServer.create(new InetSocketAddress(port), BACKLOG);
            RestServer restServer = new RestServer(httpServer);
            httpServer.createContext(NotificationHttpHandler.BASE_PATH, new NotificationHttpHandler(service, json));
            httpServer.setExecutor(restServer.executor);
            httpServer.start();
            return restServer;
        } catch (IOException e) {
            throw new UncheckedIOException("cannot start REST server on port " + port, e);
        }
    }

    public int port() {
        return server.getAddress().getPort();
    }

    @Override
    public void close() {
        server.stop(0);
        executor.shutdownNow();
    }

    /**
     * SIS #4 graceful shutdown: stop accepting new connections, give requests already in progress
     * up to {@code drainSeconds} to finish, then stop.
     */
    public void closeGracefully(int drainSeconds) {
        server.stop(drainSeconds);
        executor.shutdown();
    }
}
