package kz.highload.notification.bench;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.LongStream;
import kz.highload.notification.bench.ProtocolBenchmark.Protocol;

/** Collects measurements from all rounds and renders them as a Markdown report. */
final class BenchmarkReport {

    private final BenchmarkConfig config;
    private PayloadSizes payloadSizes;
    private final Map<Protocol, WireBytes> wireBytes = new EnumMap<>(Protocol.class);
    private final Map<String, List<long[]>> sequential = new LinkedHashMap<>();
    private final Map<Protocol, List<ConcurrentRun>> concurrent = new EnumMap<>(Protocol.class);

    BenchmarkReport(BenchmarkConfig config) {
        this.config = config;
    }

    void addPayloadSizes(PayloadSizes sizes) {
        this.payloadSizes = sizes;
    }

    void addWireSize(Protocol protocol, WireBytes bytes) {
        wireBytes.put(protocol, bytes);
    }

    void addSequential(Protocol protocol, String payload, long[] latencies) {
        sequential.computeIfAbsent(protocol + "|" + payload, ignored -> new ArrayList<>()).add(latencies);
    }

    void addConcurrent(Protocol protocol, ConcurrentRun run) {
        concurrent.computeIfAbsent(protocol, ignored -> new ArrayList<>()).add(run);
    }

    void write(int storedNotifications) throws IOException {
        String markdown = render(storedNotifications);
        Files.createDirectories(config.output());
        Path file = config.output().resolve("benchmark.md");
        Files.writeString(file, markdown);
        System.out.println(markdown);
        System.out.println("[bench] written to " + file.toAbsolutePath());
    }

    private String render(int storedNotifications) {
        StringBuilder md = new StringBuilder();
        md.append("# Benchmark: REST/JSON vs gRPC/protobuf\n\n");
        appendEnvironment(md, storedNotifications);
        appendPayloadSizes(md);
        appendWireBytes(md);
        appendSequential(md);
        appendConcurrent(md);
        return md.toString();
    }

    private void appendEnvironment(StringBuilder md, int storedNotifications) {
        md.append("Generated ").append(Instant.now()).append("  \n")
                .append("Java ").append(System.getProperty("java.version"))
                .append(", ").append(System.getProperty("os.name")).append(' ').append(System.getProperty("os.arch"))
                .append(", ").append(Runtime.getRuntime().availableProcessors()).append(" CPUs  \n")
                .append("Client and server in one JVM over localhost (no network latency): the numbers isolate "
                        + "protocol + serialization overhead.  \n")
                .append("Warm-up ").append(config.warmup()).append(" req/protocol; ")
                .append(config.rounds()).append(" rounds x ").append(config.requests())
                .append(" sequential req per payload, plus ").append(config.requests() * 2)
                .append(" req at concurrency ").append(config.concurrency()).append(" per round; ")
                .append("protocol order alternates every round.  \n")
                .append("Notifications accepted during the run: ").append(storedNotifications).append("\n\n");
    }

    private void appendPayloadSizes(StringBuilder md) {
        md.append("## 1. Serialized payload size (body only)\n\n")
                .append("| Message | JSON, bytes | protobuf, bytes | protobuf / JSON |\n")
                .append("|---|---:|---:|---:|\n");
        PayloadSizes sizes = payloadSizes;
        appendSizeRow(md, "Request, typical (order status push)", sizes.typicalJson(), sizes.typicalProto());
        appendSizeRow(md, "Request, large (promo, 3 channels, 15 params)", sizes.largeJson(), sizes.largeProto());
        appendSizeRow(md, "Response 202 / SendNotificationResponse", sizes.responseJson(), sizes.responseProto());
        md.append("\nTypical JSON request:\n\n```json\n").append(sizes.typicalJsonSample()).append("\n```\n\n");
    }

    private static void appendSizeRow(StringBuilder md, String name, int json, int proto) {
        md.append(String.format(Locale.ROOT, "| %s | %d | %d | %.0f%% |%n", name, json, proto, 100.0 * proto / json));
    }

    private void appendWireBytes(StringBuilder md) {
        md.append("## 2. Bytes on the wire per request (body + headers + framing, typical payload)\n\n")
                .append("Measured with a byte-counting TCP proxy over ").append(config.wireSamples())
                .append(" requests on a warm connection.\n\n")
                .append("| Protocol | client -> server | server -> client | total |\n")
                .append("|---|---:|---:|---:|\n");
        wireBytes.forEach((protocol, bytes) -> md.append(String.format(Locale.ROOT, "| %s | %.0f | %.0f | %.0f |%n",
                protocol, bytes.requestBytes(), bytes.responseBytes(), bytes.requestBytes() + bytes.responseBytes())));
        md.append('\n');
    }

    private void appendSequential(StringBuilder md) {
        md.append("## 3. Latency, one request in flight (microseconds, client-side, end to end)\n\n")
                .append("| Protocol | Payload | samples | p50 | p90 | p99 | p99.9 | max | mean |\n")
                .append("|---|---|---:|---:|---:|---:|---:|---:|---:|\n");
        sequential.entrySet().stream()
                .sorted(Map.Entry.comparingByKey(Comparator.reverseOrder()))
                .forEach(entry -> {
                    String[] key = entry.getKey().split("\\|");
                    LatencyStats stats = LatencyStats.of(merge(entry.getValue()));
                    md.append(String.format(Locale.ROOT, "| %s | %s | %d | %d | %d | %d | %d | %d | %.0f |%n",
                            key[0], key[1], stats.samples(), stats.p50Micros(), stats.p90Micros(), stats.p99Micros(),
                            stats.p999Micros(), stats.maxMicros(), stats.meanMicros()));
                });
        md.append('\n');
    }

    private void appendConcurrent(StringBuilder md) {
        md.append("## 4. Concurrency ").append(config.concurrency()).append(" (typical payload)\n\n")
                .append("CPU = process CPU time (client + server, same JVM) divided by requests.\n\n")
                .append("| Protocol | throughput, req/s | p50, us | p99, us | p99.9, us | CPU per request, us |\n")
                .append("|---|---:|---:|---:|---:|---:|\n");
        concurrent.forEach((protocol, runs) -> {
            LatencyStats stats = LatencyStats.of(merge(runs.stream().map(ConcurrentRun::latencies).toList()));
            double throughput = runs.stream().mapToDouble(ConcurrentRun::throughput).average().orElse(0);
            double cpu = runs.stream().mapToDouble(ConcurrentRun::cpuMicrosPerRequest).average().orElse(0);
            md.append(String.format(Locale.ROOT, "| %s | %.0f | %d | %d | %d | %.1f |%n",
                    protocol, throughput, stats.p50Micros(), stats.p99Micros(), stats.p999Micros(), cpu));
        });
        md.append('\n');
    }

    private static long[] merge(List<long[]> runs) {
        return runs.stream().flatMapToLong(LongStream::of).toArray();
    }

    record PayloadSizes(int typicalJson, int typicalProto, int largeJson, int largeProto,
                        int responseJson, int responseProto, String typicalJsonSample) {
    }

    record WireBytes(double requestBytes, double responseBytes) {
    }

    record ConcurrentRun(long[] latencies, double throughput, double cpuMicrosPerRequest) {
    }
}
