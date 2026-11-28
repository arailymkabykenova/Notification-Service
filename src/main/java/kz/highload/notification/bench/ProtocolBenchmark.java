package kz.highload.notification.bench;

import com.sun.management.OperatingSystemMXBean;
import java.lang.management.ManagementFactory;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongFunction;
import kz.highload.notification.NodeConfig;
import kz.highload.notification.NotificationNode;
import kz.highload.notification.client.ClientConfig;
import kz.highload.notification.client.GrpcNotificationClient;
import kz.highload.notification.client.NotificationClient;
import kz.highload.notification.client.RestNotificationClient;
import kz.highload.notification.domain.AcceptResult;
import kz.highload.notification.domain.NotificationRequest;
import kz.highload.notification.domain.NotificationStatus;
import kz.highload.notification.transport.grpc.ProtoMapper;
import kz.highload.notification.transport.rest.JsonCodec;
import kz.highload.notification.transport.rest.RestMapper;

/**
 * REST/JSON vs gRPC/protobuf on the same service, same machine, same client resilience code.
 *
 * <p>Measures: (1) serialized payload size, (2) real bytes on the wire per request,
 * (3) latency percentiles with one request in flight, (4) throughput, latency and CPU
 * with {@code concurrency} requests in flight. Results go to {@code results/benchmark.md}.
 *
 * <p>Run: {@code mvn -q compile exec:java -Dexec.mainClass=kz.highload.notification.bench.ProtocolBenchmark}
 */
public final class ProtocolBenchmark {

    enum Protocol { REST, GRPC }

    /** A UUID has a fixed length, so any value gives the real response size. */
    private static final String SAMPLE_ID = "8f14e45f-ceea-467a-9e1f-6e8d4b1f2a3c";

    private final BenchmarkConfig config;
    private final NotificationNode node;
    private final AtomicLong keySequence = new AtomicLong();

    private ProtocolBenchmark(BenchmarkConfig config, NotificationNode node) {
        this.config = config;
        this.node = node;
    }

    public static void main(String[] args) throws Exception {
        BenchmarkConfig config = BenchmarkConfig.fromArgs(args);
        try (NotificationNode node = NotificationNode.start(NodeConfig.forBenchmark())) {
            new ProtocolBenchmark(config, node).run();
        }
    }

    private void run() throws Exception {
        BenchmarkReport report = new BenchmarkReport(config);
        report.addPayloadSizes(measurePayloadSizes());
        for (Protocol protocol : Protocol.values()) {
            report.addWireSize(protocol, measureWireBytes(protocol));
        }

        Map<Protocol, NotificationClient> clients = new EnumMap<>(Protocol.class);
        try {
            for (Protocol protocol : Protocol.values()) {
                clients.put(protocol, connect(protocol, node.restPort(), node.grpcPort()));
            }
            log("warm-up: " + config.warmup() + " requests per protocol and payload");
            for (NotificationClient client : clients.values()) {
                runSequential(client, config.warmup(), SampleRequests::typical);
                runSequential(client, config.warmup() / 5, SampleRequests::large);
            }
            measureRounds(clients, report);
        } finally {
            clients.values().forEach(NotificationClient::close);
        }
        report.write(node.storedNotifications());
    }

    private void measureRounds(Map<Protocol, NotificationClient> clients, BenchmarkReport report) throws Exception {
        for (int round = 1; round <= config.rounds(); round++) {
            List<Protocol> order = round % 2 == 1
                    ? List.of(Protocol.REST, Protocol.GRPC)
                    : List.of(Protocol.GRPC, Protocol.REST);
            for (Protocol protocol : order) {
                log("round " + round + "/" + config.rounds() + ": " + protocol);
                NotificationClient client = clients.get(protocol);
                settle();
                long[] typical = runSequential(client, config.requests(), SampleRequests::typical);
                report.addSequential(protocol, "typical", typical);
                settle();
                long[] large = runSequential(client, config.requests(), SampleRequests::large);
                report.addSequential(protocol, "large", large);
                settle();
                report.addConcurrent(protocol, runConcurrent(client, config.requests() * 2));
            }
        }
    }

    /** Starts each phase with a clean heap so garbage from the previous phase is not billed to this one. */
    private static void settle() {
        System.gc();
    }

    private BenchmarkReport.PayloadSizes measurePayloadSizes() {
        JsonCodec json = new JsonCodec();
        NotificationRequest typical = SampleRequests.typical(1);
        NotificationRequest large = SampleRequests.large(1);
        AcceptResult accepted = new AcceptResult(SAMPLE_ID, NotificationStatus.QUEUED, false);
        return new BenchmarkReport.PayloadSizes(
                json.write(RestMapper.toBody(typical)).length, ProtoMapper.toProto(typical).getSerializedSize(),
                json.write(RestMapper.toBody(large)).length, ProtoMapper.toProto(large).getSerializedSize(),
                json.write(RestMapper.toBody(accepted)).length, ProtoMapper.toProto(accepted).getSerializedSize(),
                new String(json.write(RestMapper.toBody(typical)), StandardCharsets.UTF_8));
    }

    /** Sends requests through a byte-counting TCP proxy; connection setup is excluded by a warm-up. */
    private BenchmarkReport.WireBytes measureWireBytes(Protocol protocol) {
        int serverPort = protocol == Protocol.REST ? node.restPort() : node.grpcPort();
        try (ByteCountingProxy proxy = new ByteCountingProxy(serverPort);
             NotificationClient client = connect(protocol, proxy.port(), proxy.port())) {
            runSequential(client, config.wireSamples() / 10, SampleRequests::typical);
            proxy.resetCounters();
            runSequential(client, config.wireSamples(), SampleRequests::typical);
            return new BenchmarkReport.WireBytes(
                    (double) proxy.clientToServerBytes() / config.wireSamples(),
                    (double) proxy.serverToClientBytes() / config.wireSamples());
        }
    }

    private long[] runSequential(NotificationClient client, int count, LongFunction<NotificationRequest> payload) {
        long[] latencies = new long[count];
        for (int i = 0; i < count; i++) {
            long sequence = keySequence.incrementAndGet();
            NotificationRequest request = payload.apply(sequence);
            long start = System.nanoTime();
            client.send("bench-" + sequence, request);
            latencies[i] = System.nanoTime() - start;
        }
        return latencies;
    }

    /** {@code concurrency} virtual threads share one client; records latency, throughput and CPU per request. */
    private BenchmarkReport.ConcurrentRun runConcurrent(NotificationClient client, int total) throws Exception {
        long[] latencies = new long[total];
        AtomicInteger next = new AtomicInteger();
        var os = (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();

        long cpuBefore = os.getProcessCpuTime();
        long wallStart = System.nanoTime();
        try (ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>();
            for (int worker = 0; worker < config.concurrency(); worker++) {
                futures.add(workers.submit(() -> sendUntilDone(client, next, latencies)));
            }
            for (var future : futures) {
                future.get();
            }
        }
        long wallNanos = System.nanoTime() - wallStart;
        long cpuNanos = os.getProcessCpuTime() - cpuBefore;
        return new BenchmarkReport.ConcurrentRun(latencies, total * 1e9 / wallNanos, cpuNanos / 1e3 / total);
    }

    private void sendUntilDone(NotificationClient client, AtomicInteger next, long[] latencies) {
        for (int index = next.getAndIncrement(); index < latencies.length; index = next.getAndIncrement()) {
            long sequence = keySequence.incrementAndGet();
            NotificationRequest request = SampleRequests.typical(sequence);
            long start = System.nanoTime();
            client.send("bench-" + sequence, request);
            latencies[index] = System.nanoTime() - start;
        }
    }

    private static NotificationClient connect(Protocol protocol, int restPort, int grpcPort) {
        return protocol == Protocol.REST
                ? new RestNotificationClient(URI.create("http://localhost:" + restPort), ClientConfig.defaults())
                : new GrpcNotificationClient("localhost", grpcPort, ClientConfig.defaults());
    }

    private static void log(String message) {
        System.out.println("[bench] " + message);
    }
}
