package kz.highload.notification.ops;

import java.util.Arrays;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Supplier;

/**
 * Tiny metrics registry for SIS #4 (no Prometheus client library needed).
 * Exposed as plain text on GET /metrics of every pod:
 *
 * <pre>
 *   cache_hits 1832
 *   delivery_latency_ms{q="p99"} 41.2
 * </pre>
 *
 * Counters use {@link LongAdder} (cheap under contention). Latencies keep the last 10,000 samples
 * in a ring buffer and compute percentiles on request: enough to watch p95/p99 move during a load test.
 */
public final class Metrics {

    private static final Metrics GLOBAL = new Metrics();

    private final Map<String, LongAdder> counters = new ConcurrentHashMap<>();
    private final Map<String, Reservoir> latencies = new ConcurrentHashMap<>();
    private final Map<String, Supplier<Object>> gauges = new ConcurrentHashMap<>();

    public static Metrics global() {
        return GLOBAL;
    }

    public void increment(String name) {
        counters.computeIfAbsent(name, n -> new LongAdder()).increment();
    }

    public long count(String name) {
        LongAdder adder = counters.get(name);
        return adder == null ? 0 : adder.sum();
    }

    public void recordMillis(String name, double millis) {
        latencies.computeIfAbsent(name, n -> new Reservoir(10_000)).add(millis);
    }

    /** A value read at scrape time, e.g. the state of a circuit breaker. */
    public void gauge(String name, Supplier<Object> value) {
        gauges.put(name, value);
    }

    public String render() {
        StringBuilder out = new StringBuilder();
        new TreeMap<>(counters).forEach((name, value) -> out.append(name).append(' ').append(value.sum()).append('\n'));
        new TreeMap<>(gauges).forEach((name, value) -> out.append(name).append(' ').append(value.get()).append('\n'));
        new TreeMap<>(latencies).forEach((name, reservoir) -> {
            double[] sorted = reservoir.sorted();
            out.append(name).append("_count ").append(reservoir.total()).append('\n');
            if (sorted.length > 0) {
                for (double q : new double[] {0.50, 0.95, 0.99}) {
                    out.append(String.format(Locale.ROOT, "%s{q=\"p%d\"} %.2f%n",
                            name, Math.round(q * 100), sorted[Math.max((int) Math.ceil(q * sorted.length) - 1, 0)]));
                }
            }
        });
        return out.toString();
    }

    private static final class Reservoir {
        private final double[] values;
        private int next;
        private int size;
        private long total;

        Reservoir(int capacity) {
            values = new double[capacity];
        }

        synchronized void add(double value) {
            values[next] = value;
            next = (next + 1) % values.length;
            size = Math.min(size + 1, values.length);
            total++;
        }

        synchronized double[] sorted() {
            double[] copy = Arrays.copyOf(values, size);
            Arrays.sort(copy);
            return copy;
        }

        synchronized long total() {
            return total;
        }
    }
}
