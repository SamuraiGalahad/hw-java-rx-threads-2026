package com.mephi.threadpool;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;

public class Worker implements Runnable {
    private final CustomThreadPool pool;
    private final int queueId;
    private final BlockingQueue<Runnable> queue;
    private volatile boolean running = true;
    private volatile Thread thread;
    private volatile boolean busy;

    Worker(CustomThreadPool pool, int queueId, BlockingQueue<Runnable> queue) {
        this.pool = pool;
        this.queueId = queueId;
        this.queue = queue;
    }

    int getQueueId() {
        return queueId;
    }

    BlockingQueue<Runnable> getQueue() {
        return queue;
    }

    void stop() {
        running = false;
    }

    Thread getThread() {
        return thread;
    }

    void bindThread(Thread workerThread) {
        this.thread = workerThread;
    }

    @Override
    public void run() {
        thread = Thread.currentThread();
        String threadName = thread.getName();
        pool.onWorkerStarted(this);

        try {
            while (running && !Thread.currentThread().isInterrupted()) {
                Runnable task;
                try {
                    task = pollTask();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    if (pool.isShutdown()) {
                        continue;
                    }
                    break;
                }
                if (task == null) {
                    if (pool.isShutdown()) {
                        break;
                    }
                    if (pool.tryRemoveWorker(this)) {
                        System.out.println("[Worker] " + threadName + " idle timeout, stopping.");
                        break;
                    }
                    continue;
                }

                if (pool.isShutdownNow()) {
                    break;
                }

                pool.onWorkerBusy(this);
                busy = true;
                System.out.println("[Worker] " + threadName + " executes " + task);
                try {
                    task.run();
                } catch (RuntimeException e) {
                    System.err.println("[Worker] " + threadName + " failed on " + task + ": " + e.getMessage());
                } finally {
                    busy = false;
                    pool.onWorkerIdle(this);
                }
            }
        } finally {
            pool.onWorkerTerminated(this, !busy);
            System.out.println("[Worker] " + threadName + " terminated.");
        }
    }

    private Runnable pollTask() throws InterruptedException {
        if (pool.isShutdown()) {
            return queue.poll();
        }
        if (pool.getPoolSize() > pool.getCorePoolSize()) {
            return queue.poll(pool.getKeepAliveTime(), pool.getTimeUnit());
        }
        return queue.take();
    }
}
