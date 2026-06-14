package com.mephi.threadpool;

import com.mephi.threadpool.rejection.AbortPolicy;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class CustomThreadPool implements CustomExecutor {
    private final int corePoolSize;
    private final int maxPoolSize;
    private final long keepAliveTime;
    private final TimeUnit timeUnit;
    private final int queueSize;
    private final int minSpareThreads;
    private final String poolName;
    private final ThreadFactory threadFactory;
    private final RejectedExecutionHandler rejectedExecutionHandler;

    private final List<Worker> workers = new ArrayList<>();
    private final List<BlockingQueue<Runnable>> queues = new ArrayList<>();
    private final AtomicInteger roundRobinIndex = new AtomicInteger(0);
    private final AtomicInteger idleWorkers = new AtomicInteger(0);

    private volatile boolean shutdown;
    private volatile boolean shutdownNow;

    public CustomThreadPool(
            int corePoolSize,
            int maxPoolSize,
            long keepAliveTime,
            TimeUnit timeUnit,
            int queueSize,
            int minSpareThreads,
            String poolName
    ) {
        this(corePoolSize, maxPoolSize, keepAliveTime, timeUnit, queueSize, minSpareThreads,
                poolName, new PoolThreadFactory(poolName), new AbortPolicy());
    }

    public CustomThreadPool(
            int corePoolSize,
            int maxPoolSize,
            long keepAliveTime,
            TimeUnit timeUnit,
            int queueSize,
            int minSpareThreads,
            String poolName,
            ThreadFactory threadFactory,
            RejectedExecutionHandler rejectedExecutionHandler
    ) {
        validateParameters(corePoolSize, maxPoolSize, queueSize, minSpareThreads);

        this.corePoolSize = corePoolSize;
        this.maxPoolSize = maxPoolSize;
        this.keepAliveTime = keepAliveTime;
        this.timeUnit = timeUnit;
        this.queueSize = queueSize;
        this.minSpareThreads = minSpareThreads;
        this.poolName = poolName;
        this.threadFactory = threadFactory;
        this.rejectedExecutionHandler = rejectedExecutionHandler;

        synchronized (workers) {
            for (int i = 0; i < corePoolSize; i++) {
                addWorkerLocked();
            }
        }
    }

    private static void validateParameters(
            int corePoolSize,
            int maxPoolSize,
            int queueSize,
            int minSpareThreads
    ) {
        if (corePoolSize < 0) {
            throw new IllegalArgumentException("corePoolSize must be >= 0");
        }
        if (maxPoolSize <= 0 || maxPoolSize < corePoolSize) {
            throw new IllegalArgumentException("maxPoolSize must be > 0 and >= corePoolSize");
        }
        if (queueSize <= 0) {
            throw new IllegalArgumentException("queueSize must be > 0");
        }
        if (minSpareThreads < 0) {
            throw new IllegalArgumentException("minSpareThreads must be >= 0");
        }
    }

    @Override
    public void execute(Runnable command) {
        if (command == null) {
            throw new NullPointerException("command");
        }
        if (shutdown) {
            rejectedExecutionHandler.rejectedExecution(command, this);
            return;
        }

        ensureMinSpareThreads();

        if (offerTaskRoundRobin(command)) {
            return;
        }

        synchronized (workers) {
            if (workers.size() < maxPoolSize) {
                addWorkerLocked();
                if (offerTaskRoundRobin(command)) {
                    return;
                }
            }
        }

        if (areAllWorkersBusy() && areAllQueuesFull()) {
            rejectedExecutionHandler.rejectedExecution(command, this);
        } else if (!offerTaskRoundRobin(command)) {
            rejectedExecutionHandler.rejectedExecution(command, this);
        }
    }

    @Override
    public <T> Future<T> submit(Callable<T> callable) {
        if (callable == null) {
            throw new NullPointerException("callable");
        }
        FutureTask<T> futureTask = new FutureTask<>(callable);
        execute(futureTask);
        return futureTask;
    }

    @Override
    public void shutdown() {
        shutdown = true;
        System.out.println("[Pool] " + poolName + " shutdown initiated, waiting for queued tasks to finish.");
        wakeWorkers();
    }

    @Override
    public void shutdownNow() {
        shutdown = true;
        shutdownNow = true;
        System.out.println("[Pool] " + poolName + " shutdownNow initiated, interrupting workers.");

        synchronized (workers) {
            for (Worker worker : workers) {
                worker.stop();
            }
            for (BlockingQueue<Runnable> queue : queues) {
                queue.clear();
            }
            wakeWorkersLocked();
        }
    }

    private void wakeWorkers() {
        synchronized (workers) {
            wakeWorkersLocked();
        }
    }

    private void wakeWorkersLocked() {
        for (Worker worker : workers) {
            Thread thread = worker.getThread();
            if (thread != null) {
                thread.interrupt();
            }
        }
    }

    public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
        long deadlineNanos = System.nanoTime() + unit.toNanos(timeout);
        synchronized (workers) {
            while (!workers.isEmpty()) {
                long remainingNanos = deadlineNanos - System.nanoTime();
                if (remainingNanos <= 0) {
                    return false;
                }
                workers.wait(TimeUnit.NANOSECONDS.toMillis(remainingNanos));
            }
        }
        return true;
    }

    public int getCorePoolSize() {
        return corePoolSize;
    }

    public long getKeepAliveTime() {
        return keepAliveTime;
    }

    public TimeUnit getTimeUnit() {
        return timeUnit;
    }

    public int getPoolSize() {
        synchronized (workers) {
            return workers.size();
        }
    }

    public int getIdleWorkerCount() {
        return idleWorkers.get();
    }

    public boolean isShutdown() {
        return shutdown;
    }

    public boolean isShutdownNow() {
        return shutdownNow;
    }

    RejectedExecutionHandler getRejectedExecutionHandler() {
        return rejectedExecutionHandler;
    }

    void onWorkerStarted(Worker worker) {
        idleWorkers.incrementAndGet();
    }

    void onWorkerBusy(Worker worker) {
        idleWorkers.decrementAndGet();
    }

    void onWorkerIdle(Worker worker) {
        idleWorkers.incrementAndGet();
        if (!shutdown) {
            ensureMinSpareThreads();
        }
    }

    void onWorkerTerminated(Worker worker, boolean idle) {
        synchronized (workers) {
            int index = workers.indexOf(worker);
            if (index >= 0) {
                workers.remove(index);
                queues.remove(index);
                if (idle) {
                    idleWorkers.updateAndGet(value -> Math.max(0, value - 1));
                }
                workers.notifyAll();
            }
        }
    }

    boolean tryRemoveWorker(Worker worker) {
        synchronized (workers) {
            if (workers.size() > corePoolSize && queueEmpty(worker)) {
                worker.stop();
                Thread thread = worker.getThread();
                if (thread != null) {
                    thread.interrupt();
                }
                return true;
            }
            return false;
        }
    }

    private void ensureMinSpareThreads() {
        synchronized (workers) {
            while (idleWorkers.get() < minSpareThreads && workers.size() < maxPoolSize) {
                addWorkerLocked();
            }
        }
    }

    private boolean offerTaskRoundRobin(Runnable task) {
        List<BlockingQueue<Runnable>> snapshot;
        synchronized (workers) {
            if (queues.isEmpty()) {
                return false;
            }
            snapshot = new ArrayList<>(queues);
        }

        int startIndex = Math.floorMod(roundRobinIndex.getAndIncrement(), snapshot.size());
        for (int offset = 0; offset < snapshot.size(); offset++) {
            int queueIndex = (startIndex + offset) % snapshot.size();
            BlockingQueue<Runnable> queue = snapshot.get(queueIndex);
            if (queue.offer(task)) {
                System.out.println("[Pool] Task accepted into queue #" + queueIndex + ": " + task);
                return true;
            }
        }
        return false;
    }

    private boolean areAllQueuesFull() {
        synchronized (workers) {
            if (queues.isEmpty()) {
                return true;
            }
            for (BlockingQueue<Runnable> queue : queues) {
                if (queue.remainingCapacity() > 0) {
                    return false;
                }
            }
            return true;
        }
    }

    private boolean areAllWorkersBusy() {
        synchronized (workers) {
            return !workers.isEmpty() && idleWorkers.get() == 0;
        }
    }

    private boolean queueEmpty(Worker worker) {
        return worker.getQueue().isEmpty();
    }

    private void addWorkerLocked() {
        BlockingQueue<Runnable> queue = new ArrayBlockingQueue<>(queueSize);
        int queueId = queues.size();
        Worker worker = new Worker(this, queueId, queue);
        queues.add(queue);
        workers.add(worker);
        Thread thread = threadFactory.newThread(worker);
        worker.bindThread(thread);
        thread.start();
    }
}
