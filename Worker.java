package com.jpmorgan.taskqueue.worker;

import com.jpmorgan.taskqueue.model.Task;
import com.jpmorgan.taskqueue.queue.PriorityTaskQueue;
import com.jpmorgan.taskqueue.service.TaskRegistry;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Worker thread that continuously pulls tasks from the queue and processes them.
 *
 * Key concepts demonstrated:
 *  - Implements Runnable for thread pool compatibility
 *  - AtomicInteger for thread-safe counters (no synchronization needed)
 *  - Graceful shutdown via interrupt flag
 *  - Retry logic for transient failures
 */
public class Worker implements Runnable {

    private final String             workerId;
    private final PriorityTaskQueue  queue;
    private final TaskRegistry       registry;

    // AtomicInteger = thread-safe without synchronized blocks
    private final AtomicInteger tasksCompleted = new AtomicInteger(0);
    private final AtomicInteger tasksFailed    = new AtomicInteger(0);
    private volatile boolean    running        = true;

    public Worker(String workerId, PriorityTaskQueue queue, TaskRegistry registry) {
        this.workerId = workerId;
        this.queue    = queue;
        this.registry = registry;
    }

    @Override
    public void run() {
        System.out.printf("  [%s] Started — waiting for tasks...%n", workerId);
        while (running && !Thread.currentThread().isInterrupted()) {
            try {
                Task task = queue.dequeue();
                if (task == null) break; // shutdown signal

                processTask(task);

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        System.out.printf("  [%s] Shutting down. Done: %d | Failed: %d%n",
                workerId, tasksCompleted.get(), tasksFailed.get());
    }

    private void processTask(Task task) throws InterruptedException {
        task.markInProgress();
        System.out.printf("  [%s] ▶ Processing: %s%n", workerId, task.getTaskId());

        try {
            String result = registry.execute(task);
            task.markCompleted(result);
            tasksCompleted.incrementAndGet();
            System.out.printf("  [%s] ✔ Completed: %s  |  Result: %s  |  Time: %dms%n",
                    workerId, task.getTaskId(), result, task.getProcessingTimeMs());

        } catch (Exception e) {
            task.markFailed(e.getMessage());

            if (task.canRetry()) {
                System.out.printf("  [%s] ✘ Failed: %s — scheduling retry #%d%n",
                        workerId, task.getTaskId(), task.getRetryCount());
                Thread.sleep(500L * task.getRetryCount()); // exponential backoff
                queue.requeue(task);
            } else {
                tasksFailed.incrementAndGet();
                System.out.printf("  [%s] ✘ Permanently failed: %s — Error: %s%n",
                        workerId, task.getTaskId(), e.getMessage());
            }
        }
    }

    public void stop()                 { running = false; }
    public int  getTasksCompleted()    { return tasksCompleted.get(); }
    public int  getTasksFailed()       { return tasksFailed.get(); }
    public String getWorkerId()        { return workerId; }
}
