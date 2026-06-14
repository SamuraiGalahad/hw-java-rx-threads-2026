package com.mephi.threadpool;

import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

public class PoolThreadFactory implements ThreadFactory {
    private final String poolName;
    private final AtomicInteger threadNumber = new AtomicInteger(1);

    public PoolThreadFactory(String poolName) {
        this.poolName = poolName;
    }

    @Override
    public Thread newThread(Runnable runnable) {
        String threadName = poolName + "-worker-" + threadNumber.getAndIncrement();
        System.out.println("[ThreadFactory] Creating new thread: " + threadName);
        Thread thread = new Thread(runnable, threadName);
        thread.setDaemon(false);
        return thread;
    }
}
