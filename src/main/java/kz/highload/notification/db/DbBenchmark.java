package kz.highload.notification.db;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Supplier;
import kz.highload.notification.domain.Channel;

/**
 * SIS #3 benchmark: replays the database workload of the Notification Service and prints p50/p95/p99.
 *
 * <p>Each worker thread plays a Dispatcher instance. One loop iteration = one delivery:
 * Q1 contact, Q2 push tokens, Q3 preference, Q4 template (all reads). Every 10th iteration also stores a
 * scheduled notification (Q6). One extra thread plays the Scheduler: claims due notifications (Q5) every
 * 100 ms. That mix ~ SIS #1: many look-ups per delivery, a small share of writes.
 *
 * <pre>
 * mvn -q compile exec:java -Dexec.mainClass=kz.highload.notification.db.DbBenchmark \
 *     -Dexec.args="--label=0-baseline --pooled=false --reads=primary"
 * </pre>
 *
 * Options: --label --pooled=true|false --pool-size=10 --reads=primary|replica
 *          --threads=16 --warmup=10 --duration=30 (seconds) --users=1000000 --out=results/sis3/benchmark.md
 */
public final class DbBenchmark {

    enum Query {
        Q1_CONTACT("Q1 user contact (PK)"),
        Q2_TOKENS("Q2 push tokens of user"),
        Q3_PREFERENCE("Q3 preference check"),
        Q4_TEMPLATE("Q4 template"),
        Q5_CLAIM("Q5 scheduler claim 50 (write)"),
        Q6_SCHEDULE("Q6 insert scheduled (write)"),
        DELIVERY("= one delivery (Q1+Q2+Q3+Q4)");

        final String title;

        Query(String title) {
            this.title = title;
        }
    }

    private DbBenchmark() {
    }

    public static void main(String[] args) throws InterruptedException {
        Map<String, String> opts = parse(args);
        DbConfig config = DbConfig.fromSystemProperties()
                .withPooled(Boolean.parseBoolean(opts.getOrDefault("pooled", "true")))
                .withPoolSize(Integer.parseInt(opts.getOrDefault("pool-size", "10")))
                .withReadsOnReplica("replica".equals(opts.getOrDefault("reads", "primary")));
        String label = opts.getOrDefault("label", "run");
        int threads = Integer.parseInt(opts.getOrDefault("threads", "16"));
        Duration warmup = Duration.ofSeconds(Long.parseLong(opts.getOrDefault("warmup", "10")));
        Duration duration = Duration.ofSeconds(Long.parseLong(opts.getOrDefault("duration", "30")));
        int users = Integer.parseInt(opts.getOrDefault("users", "1000000"));
        Path out = Path.of(opts.getOrDefault("out", "results/sis3/benchmark.md"));

        System.out.printf("SIS #3 benchmark '%s': %s, %d threads + 1 scheduler, warm-up %ds, measure %ds%n",
                label, config, threads, warmup.toSeconds(), duration.toSeconds());

        try (Databases db = Databases.open(config)) {
            var preferences = new PgPreferenceStore(db.reader());
            var directory = new PgRecipientDirectory(db.reader());
            var schedule = new PgScheduleStore(db.writer());

            Instant measureFrom = Instant.now().plus(warmup);
            Instant stopAt = measureFrom.plus(duration);
            List<Worker> workers = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                workers.add(new Worker(false, users, measureFrom, stopAt, preferences, directory, schedule));
            }
            workers.add(new Worker(true, users, measureFrom, stopAt, preferences, directory, schedule));
            List<Thread> running = workers.stream().map(w -> Thread.ofPlatform().start(w)).toList();
            for (Thread t : running) {
                t.join();
            }

            String report = report(label, config, threads, duration, workers);
            System.out.println(report);
            append(out, report);
        }
    }

    /** One simulated Dispatcher thread. Keeps its own samples, so threads never contend on a shared list. */
    private static final class Worker implements Runnable {
        final Map<Query, LongList> samples = new EnumMap<>(Query.class);
        final boolean scheduler;
        final int users;
        final Instant measureFrom;
        final Instant stopAt;
        final PgPreferenceStore preferences;
        final PgRecipientDirectory directory;
        final PgScheduleStore schedule;
        long errors;

        Worker(boolean scheduler, int users, Instant measureFrom, Instant stopAt, PgPreferenceStore preferences,
               PgRecipientDirectory directory, PgScheduleStore schedule) {
            this.scheduler = scheduler;
            this.users = users;
            this.measureFrom = measureFrom;
            this.stopAt = stopAt;
            this.preferences = preferences;
            this.directory = directory;
            this.schedule = schedule;
            for (Query q : Query.values()) {
                samples.put(q, new LongList());
            }
        }

        @Override
        public void run() {
            if (scheduler) {
                runScheduler();
                return;
            }
            var random = ThreadLocalRandom.current();
            long iteration = 0;
            Instant now;
            while ((now = Instant.now()).isBefore(stopAt)) {
                boolean record = !now.isBefore(measureFrom);
                String userId = "u-" + (1 + random.nextInt(users));
                String template = "tpl_" + (1 + random.nextInt(50));
                try {
                    long start = System.nanoTime();
                    time(Query.Q1_CONTACT, record, () -> directory.contact(userId));
                    time(Query.Q2_TOKENS, record, () -> directory.pushTargets(userId));
                    time(Query.Q3_PREFERENCE, record, () -> preferences.isEnabled(userId, "promo", Channel.PUSH));
                    time(Query.Q4_TEMPLATE, record, () -> directory.templateBody(template, "push", "ru"));
                    if (record) {
                        samples.get(Query.DELIVERY).add(System.nanoTime() - start);
                    }
                    if (iteration % 10 == 0) {
                        // due within the last minute -> keeps the Scheduler's backlog topped up
                        Instant sendAt = now.minusMillis(random.nextLong(60_000));
                        time(Query.Q6_SCHEDULE, record, () -> {
                            schedule.schedule(userId, template, sendAt);
                            return null;
                        });
                    }
                } catch (RuntimeException e) {
                    if (errors++ == 0) {
                        System.err.println("first error: " + e + (e.getCause() != null ? " <- " + e.getCause() : ""));
                    }
                }
                iteration++;
            }
        }

        /** The Scheduler: every 100 ms take up to 50 due notifications. */
        private void runScheduler() {
            Instant now;
            while ((now = Instant.now()).isBefore(stopAt)) {
                boolean record = !now.isBefore(measureFrom);
                try {
                    time(Query.Q5_CLAIM, record, () -> schedule.claimDue(50));
                    Thread.sleep(100);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                } catch (RuntimeException e) {
                    errors++;
                }
            }
        }

        private void time(Query query, boolean record, Supplier<?> call) {
            long start = System.nanoTime();
            call.get();
            if (record) {
                samples.get(query).add(System.nanoTime() - start);
            }
        }
    }

    private static String report(String label, DbConfig config, int threads, Duration duration, List<Worker> workers) {
        StringBuilder sb = new StringBuilder();
        long errors = workers.stream().mapToLong(w -> w.errors).sum();
        sb.append("\n### ").append(label).append('\n')
          .append(LocalDateTime.now().format(DateTimeFormatter.ISO_LOCAL_DATE_TIME).substring(0, 19))
          .append(", ").append(config).append(", ").append(threads).append(" threads + 1 scheduler, ")
          .append(duration.toSeconds()).append(" s, errors: ").append(errors).append("\n\n")
          .append("| Query | count | per s | p50 ms | p95 ms | p99 ms | max ms |\n")
          .append("|---|---:|---:|---:|---:|---:|---:|\n");
        for (Query q : Query.values()) {
            long[] all = workers.stream().flatMapToLong(w -> Arrays.stream(w.samples.get(q).toArray())).toArray();
            if (all.length == 0) {
                continue;
            }
            Arrays.sort(all);
            sb.append(String.format(Locale.ROOT, "| %s | %d | %.0f | %.2f | %.2f | %.2f | %.2f |%n",
                    q.title, all.length, all.length / (double) duration.toSeconds(),
                    ms(percentile(all, 0.50)), ms(percentile(all, 0.95)), ms(percentile(all, 0.99)),
                    ms(all[all.length - 1])));
        }
        return sb.toString();
    }

    /** Nearest-rank percentile: the value below which {@code q} of all samples fall. */
    static long percentile(long[] sorted, double q) {
        int rank = (int) Math.ceil(q * sorted.length);
        return sorted[Math.max(rank - 1, 0)];
    }

    private static double ms(long nanos) {
        return nanos / 1_000_000.0;
    }

    private static void append(Path file, String text) {
        try {
            Files.createDirectories(file.toAbsolutePath().getParent());
            Files.writeString(file, text, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            System.out.println("appended to " + file);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static Map<String, String> parse(String[] args) {
        Map<String, String> opts = new java.util.HashMap<>();
        for (String arg : args) {
            if (arg.startsWith("--") && arg.contains("=")) {
                int eq = arg.indexOf('=');
                opts.put(arg.substring(2, eq), arg.substring(eq + 1));
            }
        }
        return opts;
    }

    /** Growable long[]: avoids boxing millions of Long objects (that would itself disturb the timings via GC). */
    private static final class LongList {
        private long[] data = new long[1024];
        private int size;

        void add(long value) {
            if (size == data.length) {
                data = Arrays.copyOf(data, size * 2);
            }
            data[size++] = value;
        }

        long[] toArray() {
            return Arrays.copyOf(data, size);
        }
    }
}
