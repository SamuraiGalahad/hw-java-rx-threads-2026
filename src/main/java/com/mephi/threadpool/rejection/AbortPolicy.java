package com.mephi.threadpool.rejection;

import com.mephi.threadpool.CustomThreadPool;
import com.mephi.threadpool.RejectedExecutionException;
import com.mephi.threadpool.RejectedExecutionHandler;

public class AbortPolicy implements RejectedExecutionHandler {
    @Override
    public void rejectedExecution(Runnable task, CustomThreadPool executor) {
        System.out.println("[Rejected] Task " + task + " was rejected due to overload!");
        throw new RejectedExecutionException("Pool is overloaded, task rejected: " + task);
    }
}
