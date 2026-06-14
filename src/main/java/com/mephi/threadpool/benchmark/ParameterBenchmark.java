package com.mephi.threadpool.benchmark;

import com.mephi.threadpool.CustomThreadPool;
import com.mephi.threadpool.PoolThreadFactory;
import com.mephi.threadpool.RejectedExecutionException;
import com.mephi.threadpool.rejection.AbortPolicy;

import java.io.OutputStream;
import java.io.PrintStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class ParameterBenchmark {

    private static final int TASK_DURATION_MS = 5;
    private static final int CORE = 2;
    private static final int MAX = 6;
    private static final int WARMUP_TASKS = 10;
    private static final int SUSTAINED_TASKS = 60;
    private static final int BURST_TASKS = 120;
    private static final long IDLE_BEFORE_COLD_START_MS = 2_000;

    record Config(String label, long keepAliveSec, int queueSize, int minSpareThreads) {}

    record Result(
            Config config,
            int sustainedCompleted,
            int sustainedRejected,
            int burstCompleted,
            int burstRejected,
            int maxPoolSizeReached,
            double sustainedThroughput,
            double avgLatencyMs,
            double p95LatencyMs,
            long coldStartMs,
            int poolSizeAfterIdle
    ) {}

    public static void main(String[] args) throws Exception {
        log("=== Parameter research (CustomThreadPool) ===");
        log("Hardware: " + System.getProperty("os.name") + ", "
                + Runtime.getRuntime().availableProcessors() + " CPU cores");
        log("Sustained load: " + SUSTAINED_TASKS + " tasks submitted sequentially");
        log("Burst load: " + BURST_TASKS + " tasks submitted at once");
        log("Task duration: " + TASK_DURATION_MS + " ms, core=" + CORE + ", max=" + MAX);
        log("");

        List<Config> configs = List.of(
                new Config("A", 1, 2, 0),
                new Config("B", 5, 5, 1),
                new Config("C", 10, 10, 2),
                new Config("D", 5, 1, 0),
                new Config("E", 5, 5, 0),
                new Config("F", 5, 5, 2)
        );

        log("| Config | keepAlive | queue | minSpare | sustained | burst ok | burst rej | maxPool | throughput | avg ms | p95 ms | cold ms | pool idle |");
        log("|--------|-----------|-------|----------|-----------|----------|-----------|---------|------------|--------|--------|---------|-----------|");

        List<Result> results = new ArrayList<>();
        Result baseline = null;

        for (Config config : configs) {
            log("Running config " + config.label + "...");
            Result result = runScenario(config);
            results.add(result);
            if ("B".equals(config.label())) {
                baseline = result;
            }
            printRow(result);
        }

        Result bestThroughput = results.stream()
                .max(Comparator.comparingDouble(Result::sustainedThroughput))
                .orElseThrow();
        Result lowestLatency = results.stream()
                .filter(r -> r.sustainedRejected() == 0)
                .min(Comparator.comparingDouble(Result::avgLatencyMs))
                .orElseThrow();
        Result bestColdStart = results.stream()
                .min(Comparator.comparingLong(Result::coldStartMs))
                .orElseThrow();

        log("");
        log("Best sustained throughput: config " + bestThroughput.config().label()
                + " (" + fmt(bestThroughput.sustainedThroughput()) + " tasks/s)");
        log("Lowest avg latency: config " + lowestLatency.config().label()
                + " (" + fmt(lowestLatency.avgLatencyMs()) + " ms)");
        log("Fastest cold start: config " + bestColdStart.config().label()
                + " (" + bestColdStart.coldStartMs() + " ms)");

        log("");
        log("=== Comparison with ThreadPoolExecutor (config B) ===");
        if (baseline != null) {
            runJdkComparison(baseline);
        }
        log("Done.");
    }

    private static Result runScenario(Config config) throws Exception {
        PrintStream savedOut = System.out;
        System.setOut(silentStream());

        CustomThreadPool pool = new CustomThreadPool(
                CORE, MAX,
                config.keepAliveSec(), TimeUnit.SECONDS,
                config.queueSize(), config.minSpareThreads(),
                "bench-" + config.label(),
                new PoolThreadFactory("bench-" + config.label()),
                new AbortPolicy()
        );

        AtomicInteger maxPool = new AtomicInteger(pool.getPoolSize());

        try {
            warmUp(pool, maxPool);

            List<Long> latencies = new ArrayList<>(SUSTAINED_TASKS);
            AtomicInteger sustainedRejected = new AtomicInteger();

            long sustainedStart = System.nanoTime();
            int sustainedCompleted = runSustainedLoad(pool, latencies, sustainedRejected);
            long sustainedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - sustainedStart);
            maxPool.set(Math.max(maxPool.get(), pool.getPoolSize()));

            AtomicInteger burstRejected = new AtomicInteger();
            int burstCompleted = runBurstLoad(pool, burstRejected);
            maxPool.set(Math.max(maxPool.get(), pool.getPoolSize()));

            Thread.sleep(IDLE_BEFORE_COLD_START_MS);
            int poolSizeAfterIdle = pool.getPoolSize();
            long coldStartMs = measureColdStartLatency(pool);

            double throughput = sustainedCompleted * 1000.0 / Math.max(1, sustainedMs);
            double avg = latencies.stream().mapToLong(Long::longValue).average().orElse(0);
            double p95 = percentile(latencies, 95);

            shutdownPool(pool);

            return new Result(
                    config,
                    sustainedCompleted,
                    sustainedRejected.get(),
                    burstCompleted,
                    burstRejected.get(),
                    maxPool.get(),
                    throughput,
                    avg,
                    p95,
                    coldStartMs,
                    poolSizeAfterIdle
            );
        } finally {
            System.setOut(savedOut);
        }
    }

    private static int runSustainedLoad(
            CustomThreadPool pool,
            List<Long> latencies,
            AtomicInteger rejected
    ) throws InterruptedException {
        int completed = 0;
        for (int i = 0; i < SUSTAINED_TASKS; i++) {
            CountDownLatch taskDone = new CountDownLatch(1);
            long submitNs = System.nanoTime();
            try {
                pool.execute(() -> {
                    synchronized (latencies) {
                        latencies.add(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - submitNs));
                    }
                    sleep(TASK_DURATION_MS);
                    taskDone.countDown();
                });
                taskDone.await(10, TimeUnit.SECONDS);
                completed++;
            } catch (RejectedExecutionException e) {
                rejected.incrementAndGet();
            }
        }
        return completed;
    }

    private static int runBurstLoad(CustomThreadPool pool, AtomicInteger rejected) throws InterruptedException {
        CountDownLatch done = new CountDownLatch(BURST_TASKS);
        for (int i = 0; i < BURST_TASKS; i++) {
            try {
                pool.execute(() -> {
                    sleep(TASK_DURATION_MS);
                    done.countDown();
                });
            } catch (RejectedExecutionException e) {
                rejected.incrementAndGet();
                done.countDown();
            }
        }
        if (!done.await(30, TimeUnit.SECONDS)) {
            throw new IllegalStateException("Burst load timeout");
        }
        return BURST_TASKS - rejected.get();
    }

    private static long measureColdStartLatency(CustomThreadPool pool) throws InterruptedException {
        CountDownLatch started = new CountDownLatch(1);
        long submitNs = System.nanoTime();
        pool.execute(() -> {
            started.countDown();
            sleep(TASK_DURATION_MS);
        });
        if (!started.await(5, TimeUnit.SECONDS)) {
            return -1;
        }
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - submitNs);
    }

    private static void warmUp(CustomThreadPool pool, AtomicInteger maxPool) throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(WARMUP_TASKS);
        for (int i = 0; i < WARMUP_TASKS; i++) {
            pool.execute(() -> {
                sleep(TASK_DURATION_MS);
                latch.countDown();
            });
        }
        if (!latch.await(15, TimeUnit.SECONDS)) {
            throw new IllegalStateException("Warmup timeout");
        }
        maxPool.set(Math.max(maxPool.get(), pool.getPoolSize()));
        Thread.sleep(100);
    }

    private static void shutdownPool(CustomThreadPool pool) throws InterruptedException {
        pool.shutdown();
        if (!pool.awaitTermination(5, TimeUnit.SECONDS)) {
            pool.shutdownNow();
            pool.awaitTermination(2, TimeUnit.SECONDS);
        }
    }

    private static void runJdkComparison(Result customBaseline) throws InterruptedException {
        Config baseline = customBaseline.config();
        PrintStream savedOut = System.out;
        System.setOut(silentStream());

        ThreadPoolExecutor jdkPool = new ThreadPoolExecutor(
                CORE, MAX,
                baseline.keepAliveSec(), TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(baseline.queueSize() * CORE),
                r -> new Thread(r, "jdk-bench-worker"),
                new ThreadPoolExecutor.AbortPolicy()
        );

        try {
            CountDownLatch warmup = new CountDownLatch(WARMUP_TASKS);
            for (int i = 0; i < WARMUP_TASKS; i++) {
                jdkPool.execute(() -> {
                    sleep(TASK_DURATION_MS);
                    warmup.countDown();
                });
            }
            warmup.await(15, TimeUnit.SECONDS);

            List<Long> latencies = new ArrayList<>(SUSTAINED_TASKS);
            AtomicInteger rejected = new AtomicInteger();
            int completed = 0;
            long start = System.nanoTime();

            for (int i = 0; i < SUSTAINED_TASKS; i++) {
                CountDownLatch taskDone = new CountDownLatch(1);
                long submitNs = System.nanoTime();
                try {
                    jdkPool.execute(() -> {
                        synchronized (latencies) {
                            latencies.add(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - submitNs));
                        }
                        sleep(TASK_DURATION_MS);
                        taskDone.countDown();
                    });
                    taskDone.await(10, TimeUnit.SECONDS);
                    completed++;
                } catch (java.util.concurrent.RejectedExecutionException e) {
                    rejected.incrementAndGet();
                }
            }

            long totalMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            double throughput = completed * 1000.0 / Math.max(1, totalMs);
            double avg = latencies.stream().mapToLong(Long::longValue).average().orElse(0);
            double p95 = percentile(latencies, 95);

            System.setOut(savedOut);
            log(String.format("CustomThreadPool (B): throughput=%s tasks/s, avg=%s ms, p95=%s ms, rejected=%d",
                    fmt(customBaseline.sustainedThroughput()), fmt(customBaseline.avgLatencyMs()),
                    fmt(customBaseline.p95LatencyMs()), customBaseline.sustainedRejected()));
            log(String.format("ThreadPoolExecutor (B): throughput=%s tasks/s, avg=%s ms, p95=%s ms, rejected=%d",
                    fmt(throughput), fmt(avg), fmt(p95), rejected.get()));
        } finally {
            System.setOut(savedOut);
            jdkPool.shutdown();
            jdkPool.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    private static void printRow(Result result) {
        Config c = result.config();
        log(String.format("| %s | %ds | %d | %d | %d/%d | %d | %d | %d | %s | %s | %s | %d | %d |",
                c.label(), c.keepAliveSec(), c.queueSize(), c.minSpareThreads(),
                result.sustainedCompleted(), SUSTAINED_TASKS,
                result.burstCompleted(), result.burstRejected(),
                result.maxPoolSizeReached(),
                fmt(result.sustainedThroughput()),
                fmt(result.avgLatencyMs()),
                fmt(result.p95LatencyMs()),
                result.coldStartMs(),
                result.poolSizeAfterIdle()));
    }

    private static PrintStream silentStream() {
        return new PrintStream(OutputStream.nullOutputStream());
    }

    private static void log(String message) {
        System.out.println(message);
        System.out.flush();
    }

    private static String fmt(double value) {
        return String.format("%.2f", value);
    }

    private static double percentile(List<Long> values, int percentile) {
        if (values.isEmpty()) {
            return 0;
        }
        Long[] sorted = values.toArray(new Long[0]);
        Arrays.sort(sorted);
        int index = (int) Math.ceil(percentile / 100.0 * sorted.length) - 1;
        index = Math.max(0, Math.min(index, sorted.length - 1));
        return sorted[index];
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
