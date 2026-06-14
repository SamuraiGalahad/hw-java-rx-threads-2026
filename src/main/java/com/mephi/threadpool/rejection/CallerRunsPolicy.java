package com.mephi.threadpool.rejection;

import com.mephi.threadpool.CustomThreadPool;
import com.mephi.threadpool.RejectedExecutionHandler;

public class CallerRunsPolicy implements RejectedExecutionHandler {
    @Override
    public void rejectedExecution(Runnable task, CustomThreadPool executor) {
        System.out.println("[Rejected] Task " + task + " was rejected by pool, executing in caller thread.");
        if (!executor.isShutdown()) {
            task.run();
        }
    }
}
