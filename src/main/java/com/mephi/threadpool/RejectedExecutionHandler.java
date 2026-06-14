package com.mephi.threadpool;

@FunctionalInterface
public interface RejectedExecutionHandler {
    void rejectedExecution(Runnable task, CustomThreadPool executor);
}
