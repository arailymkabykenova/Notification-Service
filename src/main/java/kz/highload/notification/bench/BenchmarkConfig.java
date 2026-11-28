package kz.highload.notification.bench;

import java.nio.file.Path;

/**
 * Benchmark parameters, overridable as --name=value arguments.
 *
 * @param warmup      requests per protocol before measuring (lets the JIT compile both code paths)
 * @param requests    measured sequential requests per protocol per round
 * @param concurrency in-flight requests in the throughput test
 * @param rounds      measurement rounds; protocols alternate order every round to cancel drift
 */
record BenchmarkConfig(int warmup, int requests, int concurrency, int rounds, int wireSamples, Path output) {

    static BenchmarkConfig fromArgs(String[] args) {
        int warmup = 5_000;
        int requests = 5_000;
        int concurrency = 32;
        int rounds = 3;
        int wireSamples = 1_000;
        Path output = Path.of("results");
        for (String arg : args) {
            String[] pair = arg.replaceFirst("^--", "").split("=", 2);
            if (pair.length != 2) {
                throw new IllegalArgumentException("expected --name=value, got " + arg);
            }
            switch (pair[0]) {
                case "warmup" -> warmup = Integer.parseInt(pair[1]);
                case "requests" -> requests = Integer.parseInt(pair[1]);
                case "concurrency" -> concurrency = Integer.parseInt(pair[1]);
                case "rounds" -> rounds = Integer.parseInt(pair[1]);
                case "wire-samples" -> wireSamples = Integer.parseInt(pair[1]);
                case "output" -> output = Path.of(pair[1]);
                default -> throw new IllegalArgumentException("unknown option " + pair[0]);
            }
        }
        return new BenchmarkConfig(warmup, requests, concurrency, rounds, wireSamples, output);
    }
}
