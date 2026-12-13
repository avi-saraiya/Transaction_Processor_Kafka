package com.example.ftp.loadgen;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Rate-controlled synthetic workload for the Transaction API. SYNTHETIC DATA ONLY.
 *
 * <pre>
 * java -jar load-generator/target/load-generator-0.1.0-SNAPSHOT.jar \
 *      --count=5000 --rate=200 --accounts=200 --run-id=expA-1 [--url=http://localhost:8080]
 *      [--account-offset=0] [--debit-ratio=0.3] [--max-in-flight=64] [--seed=42]
 * </pre>
 *
 * <ul>
 *   <li><b>Open-loop rate control:</b> request i is scheduled at {@code start + i/rate}, whatever the
 *       latency of earlier requests. A closed loop (wait for a response, then send the next) slows down
 *       when the system slows down and hides latency ("coordinated omission"). {@code --max-in-flight}
 *       bounds concurrency so the generator itself can't run out of resources.</li>
 *   <li>Every transactionId is {@code <run-id>-<n>}, so the server-side results of a run can be selected in
 *       SQL ({@code scripts/experiment-report.sh <run-id>}). True end-to-end latency is measured there,
 *       from server timestamps. This tool reports only HTTP-side numbers.</li>
 *   <li>Accounts {@code acct-(1000+offset) .. acct-(1000+offset+accounts-1)} (synthetic seeds: acct-1000..acct-2999).</li>
 *   <li>A fixed {@code --seed} makes the workload (accounts, types, amounts) reproducible across runs.</li>
 * </ul>
 */
public final class LoadGenerator {

    record Config(URI url, int count, double rate, int accounts, int accountOffset, double debitRatio,
            int maxInFlight, String runId, long seed) {

        static Config parse(String[] args) {
            Map<String, String> a = new TreeMap<>();
            for (String arg : args) {
                if (!arg.startsWith("--") || !arg.contains("=")) {
                    throw new IllegalArgumentException("Expected --key=value but got: " + arg);
                }
                a.put(arg.substring(2, arg.indexOf('=')), arg.substring(arg.indexOf('=') + 1));
            }
            Config c = new Config(
                    URI.create(a.getOrDefault("url", "http://localhost:8080") + "/api/v1/transactions"),
                    Integer.parseInt(a.getOrDefault("count", "1000")),
                    Double.parseDouble(a.getOrDefault("rate", "100")),
                    Integer.parseInt(a.getOrDefault("accounts", "100")),
                    Integer.parseInt(a.getOrDefault("account-offset", "0")),
                    Double.parseDouble(a.getOrDefault("debit-ratio", "0.3")),
                    Integer.parseInt(a.getOrDefault("max-in-flight", "64")),
                    a.getOrDefault("run-id", "run-" + Instant.now().getEpochSecond()),
                    Long.parseLong(a.getOrDefault("seed", "42")));
            // Zero/negative values would divide by zero (rate, accounts) or block forever (max-in-flight).
            if (c.count < 1 || c.rate <= 0 || c.accounts < 1 || c.accountOffset < 0 || c.maxInFlight < 1
                    || c.debitRatio < 0 || c.debitRatio > 1) {
                throw new IllegalArgumentException(
                        "count, rate, accounts, max-in-flight must be positive; account-offset >= 0; debit-ratio in [0,1]");
            }
            if (c.accountOffset + c.accounts > 2000) {
                throw new IllegalArgumentException("Only synthetic accounts acct-1000..acct-2999 exist");
            }
            if (!c.runId.matches("[A-Za-z0-9._-]{1,40}")) {
                throw new IllegalArgumentException("run-id must match [A-Za-z0-9._-]{1,40}");
            }
            return c;
        }
    }

    /** Builds the JSON body of request number {@code i}. Deterministic for a given seed. */
    static String body(Config c, int i, SplittableRandom rnd) {
        String txn = c.runId() + "-" + i;
        String account = "acct-" + (1000 + c.accountOffset() + (i % c.accounts()));
        String type = rnd.nextDouble() < c.debitRatio() ? "DEBIT" : "CREDIT";
        // 1.00 .. 100.99. Small debits keep synthetic balances positive (no business rejections in the data).
        String amount = String.format(Locale.ROOT, "%d.%02d", 1 + rnd.nextInt(100), rnd.nextInt(100));
        return """
                {"transactionId":"%s","idempotencyKey":"%s","accountId":"%s","type":"%s","amount":%s,\
                "currency":"CAD","merchant":"Load Generator","occurredAt":"%s"}"""
                .formatted(txn, "k-" + txn, account, type, amount, Instant.now());
    }

    static long percentile(List<Long> sorted, double p) {
        if (sorted.isEmpty()) {
            return 0;
        }
        int idx = (int) Math.ceil(p / 100.0 * sorted.size()) - 1;
        return sorted.get(Math.max(0, Math.min(idx, sorted.size() - 1)));
    }

    public static void main(String[] args) throws Exception {
        Config c = Config.parse(args);
        System.out.printf("Load generator: run-id=%s count=%d rate=%.0f/s accounts=%d (acct-%d..acct-%d) "
                        + "debit-ratio=%.2f max-in-flight=%d url=%s%n", c.runId(), c.count(), c.rate(), c.accounts(),
                1000 + c.accountOffset(), 1000 + c.accountOffset() + c.accounts() - 1, c.debitRatio(),
                c.maxInFlight(), c.url());

        HttpClient http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(5)).build();
        SplittableRandom rnd = new SplittableRandom(c.seed());
        Semaphore inFlight = new Semaphore(c.maxInFlight());
        Map<String, AtomicLong> statuses = new ConcurrentHashMap<>();
        List<Long> latenciesMicros = Collections.synchronizedList(new ArrayList<>(c.count()));
        AtomicLong lateStarts = new AtomicLong();

        long intervalNanos = (long) (1_000_000_000L / c.rate());
        long start = System.nanoTime();
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < c.count(); i++) {
                long scheduled = start + i * intervalNanos;
                long wait = scheduled - System.nanoTime();
                if (wait > 0) {
                    TimeUnit.NANOSECONDS.sleep(wait);
                } else if (wait < -intervalNanos) {
                    lateStarts.incrementAndGet(); // the generator fell behind its own schedule
                }
                String body = body(c, i, rnd);
                inFlight.acquire();
                pool.submit(() -> {
                    long t0 = System.nanoTime();
                    String key;
                    try {
                        HttpResponse<Void> r = http.send(HttpRequest.newBuilder(c.url())
                                        .timeout(Duration.ofSeconds(30))
                                        .header("Content-Type", "application/json")
                                        .POST(HttpRequest.BodyPublishers.ofString(body)).build(),
                                HttpResponse.BodyHandlers.discarding());
                        key = Integer.toString(r.statusCode());
                        latenciesMicros.add((System.nanoTime() - t0) / 1_000);
                    } catch (Exception e) {
                        key = "error:" + e.getClass().getSimpleName();
                    } finally {
                        inFlight.release();
                    }
                    statuses.computeIfAbsent(key, k -> new AtomicLong()).incrementAndGet();
                });
            }
        } // waits for all in-flight requests
        double seconds = (System.nanoTime() - start) / 1e9;

        List<Long> sorted = new ArrayList<>(latenciesMicros);
        Collections.sort(sorted);
        long ok = statuses.getOrDefault("201", new AtomicLong()).get();
        System.out.printf("Done in %.2fs. Achieved send rate %.1f/s (target %.0f/s). Late starts: %d%n",
                seconds, c.count() / seconds, c.rate(), lateStarts.get());
        System.out.println("HTTP status counts: " + new TreeMap<>(statuses));
        System.out.printf("HTTP latency ms: p50=%.1f p95=%.1f p99=%.1f max=%.1f%n",
                percentile(sorted, 50) / 1000.0, percentile(sorted, 95) / 1000.0, percentile(sorted, 99) / 1000.0,
                sorted.isEmpty() ? 0.0 : sorted.getLast() / 1000.0);
        // Machine-readable line for scripts.
        System.out.printf(Locale.ROOT, "RESULT run_id=%s sent=%d accepted=%d errors=%d seconds=%.2f "
                        + "send_rate=%.1f http_p50_ms=%.1f http_p95_ms=%.1f%n",
                c.runId(), c.count(), ok, c.count() - ok, seconds, c.count() / seconds,
                percentile(sorted, 50) / 1000.0, percentile(sorted, 95) / 1000.0);
        if (ok != c.count()) {
            System.exit(2);
        }
    }

    private LoadGenerator() {
    }
}
