package kz.highload.notification.bench;

import java.util.Arrays;

/** Percentiles in microseconds. p99 matters more than the mean: the NFR is "p99 &lt; 100 ms". */
record LatencyStats(int samples, double meanMicros, long p50Micros, long p90Micros, long p99Micros,
                    long p999Micros, long maxMicros) {

    private static final long NANOS_PER_MICRO = 1_000;

    static LatencyStats of(long[] latenciesNanos) {
        long[] sorted = latenciesNanos.clone();
        Arrays.sort(sorted);
        double mean = Arrays.stream(sorted).average().orElse(0) / NANOS_PER_MICRO;
        return new LatencyStats(sorted.length, mean,
                percentile(sorted, 0.50), percentile(sorted, 0.90), percentile(sorted, 0.99),
                percentile(sorted, 0.999), sorted[sorted.length - 1] / NANOS_PER_MICRO);
    }

    /** Nearest-rank percentile. */
    private static long percentile(long[] sorted, double quantile) {
        int rank = (int) Math.ceil(quantile * sorted.length);
        return sorted[Math.max(rank - 1, 0)] / NANOS_PER_MICRO;
    }
}
