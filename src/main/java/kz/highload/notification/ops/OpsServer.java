package kz.highload.notification.ops;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

/**
 * Operational endpoints for Kubernetes, on their own port (8081) in every pod:
 *
 * <pre>
 *   GET /health/live   200 while the JVM is alive                  -> livenessProbe  (restart if it fails)
 *   GET /health/ready  200 only when dependencies are usable and we -> readinessProbe (remove from Service
 *                      are not shutting down; otherwise 503            endpoints, no traffic, no restart)
 *   GET /metrics       counters, gauges and p50/p95/p99 as text
 * </pre>
 *
 * Liveness is deliberately trivial: if it checked Kafka or PostgreSQL, an outage of a dependency
 * would make Kubernetes restart every pod in a loop, which cannot fix the dependency.
 */
public final class OpsServer implements AutoCloseable {

    private final HttpServer server;
    private final AtomicBoolean shuttingDown = new AtomicBoolean(false);

    private OpsServer(HttpServer server) {
        this.server = server;
    }

    public static OpsServer start(int port, BooleanSupplier dependenciesReady, Metrics metrics) {
        try {
            HttpServer http = HttpServer.create(new InetSocketAddress(port), 64);
            OpsServer ops = new OpsServer(http);
            http.createContext("/health/live", exchange -> respond(exchange, 200, "alive"));
            http.createContext("/health/ready", exchange -> {
                boolean ready = !ops.shuttingDown.get() && dependenciesReady.getAsBoolean();
                respond(exchange, ready ? 200 : 503, ready ? "ready" : "not ready");
            });
            http.createContext("/metrics", exchange -> respond(exchange, 200, metrics.render()));
            // Dedicated platform threads, NOT the virtual threads that serve the API: under overload the request
            // threads can starve the scheduler, and a probe that cannot answer gets a healthy-but-busy pod
            // killed by its liveness probe (measured in experiment 1, run 4). Bulkhead for health checks.
            http.setExecutor(Executors.newFixedThreadPool(2, Thread.ofPlatform().name("ops-", 0).daemon().factory()));
            http.start();
            return ops;
        } catch (IOException e) {
            throw new UncheckedIOException("cannot start ops server on port " + port, e);
        }
    }

    /** Step 1 of graceful shutdown: readiness turns 503, Kubernetes stops sending new traffic. */
    public void markShuttingDown() {
        shuttingDown.set(true);
    }

    private static void respond(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "text/plain; charset=utf-8");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
        exchange.close();
    }

    @Override
    public void close() {
        server.stop(0);
    }
}
