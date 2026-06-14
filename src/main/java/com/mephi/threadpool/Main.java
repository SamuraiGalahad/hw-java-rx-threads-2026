package com.mephi.threadpool;

import com.mephi.threadpool.rejection.AbortPolicy;
import com.mephi.threadpool.rejection.CallerRunsPolicy;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class Main {
    public static void main(String[] args) throws Exception {
        System.out.println("=== Demo 1: normal workload and graceful shutdown ===");
        runNormalDemo();

        System.out.println();
        System.out.println("=== Demo 2: overload with AbortPolicy ===");
        runOverloadDemo(new AbortPolicy());

        System.out.println();
        System.out.println("=== Demo 3: overload with CallerRunsPolicy ===");
        runOverloadDemo(new CallerRunsPolicy());
    }

    private static void runNormalDemo() throws InterruptedException {
        CustomThreadPool pool = new CustomThreadPool(
                2,
                4,
                5,
                TimeUnit.SECONDS,
                5,
                1,
                "MyPool"
        );

        List<Future<String>> futures = new ArrayList<>();
        for (int i = 1; i <= 8; i++) {
            int taskId = i;
            futures.add(pool.submit(sleepingTask(taskId, 500)));
        }

        Thread.sleep(1500);
        System.out.println("[Main] Pool size=" + pool.getPoolSize()
                + ", idle workers=" + pool.getIdleWorkerCount());

        pool.shutdown();
        for (Future<String> future : futures) {
            try {
                System.out.println("[Main] Task result: " + future.get());
            } catch (Exception e) {
                System.out.println("[Main] Task failed: " + e.getMessage());
            }
        }

        boolean terminated = pool.awaitTermination(30, TimeUnit.SECONDS);
        System.out.println("[Main] Pool terminated: " + terminated
                + ", remaining workers=" + pool.getPoolSize());
    }

    private static void runOverloadDemo(RejectedExecutionHandler handler) throws InterruptedException {
        CustomThreadPool pool = new CustomThreadPool(
                2,
                2,
                2,
                TimeUnit.SECONDS,
                2,
                0,
                "OverloadPool",
                new PoolThreadFactory("OverloadPool"),
                handler
        );

        AtomicInteger accepted = new AtomicInteger();
        AtomicInteger rejected = new AtomicInteger();

        for (int i = 1; i <= 12; i++) {
            int taskId = i;
            Runnable task = () -> {
                System.out.println("[Task-" + taskId + "] started");
                sleepQuietly(1000);
                System.out.println("[Task-" + taskId + "] finished");
            };

            try {
                pool.execute(task);
                accepted.incrementAndGet();
            } catch (RejectedExecutionException e) {
                rejected.incrementAndGet();
            }
        }

        Thread.sleep(5000);
        pool.shutdown();
        pool.awaitTermination(15, TimeUnit.SECONDS);

        System.out.println("[Main] Overload summary: accepted=" + accepted.get()
                + ", rejected=" + rejected.get());
    }

    private static Callable<String> sleepingTask(int taskId, long millis) {
        return () -> {
            System.out.println("[Task-" + taskId + "] started");
            sleepQuietly(millis);
            System.out.println("[Task-" + taskId + "] finished");
            return "task-" + taskId;
        };
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
