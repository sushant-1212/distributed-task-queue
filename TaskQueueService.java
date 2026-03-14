package com.jpmorgan.taskqueue.service;

import com.jpmorgan.taskqueue.model.Task;
import com.jpmorgan.taskqueue.queue.PriorityTaskQueue;
import com.jpmorgan.taskqueue.worker.Worker;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Registry maps task types to their handler logic.
 * Simulates real financial transaction task processing.
 */
class TaskHandlerRegistry {
    private static final Random rng = new Random();

    public static String handle(Task task) throws Exception {
        // Simulate processing time
        Thread.sleep(200 + rng.nextInt(600));

        return switch (task.getTaskType()) {
            case "PAYMENT"     -> processPayment(task.getPayload());
            case "RISK_CHECK"  -> runRiskCheck(task.getPayload());
            case "REPORT_GEN"  -> generateReport(task.getPayload());
            case "EMAIL_ALERT" -> sendEmailAlert(task.getPayload());
            case "AUDIT_LOG"   -> writeAuditLog(task.getPayload());
            default            -> "Processed: " + task.getPayload();
        };
    }

    private static String processPayment(String payload) throws Exception {
        if (rng.nextInt(10) < 2) throw new Exception("Payment gateway timeout"); // 20% transient fail
        return "TXN-" + UUID.randomUUID().toString().substring(0, 6).toUpperCase() + " SETTLED";
    }

    private static String runRiskCheck(String payload)  { return "RISK_SCORE=0." + (30 + rng.nextInt(60)); }
    private static String generateReport(String payload) { return "REPORT_" + payload + "_GENERATED"; }
    private static String sendEmailAlert(String payload) { return "EMAIL_SENT to " + payload; }
    private static String writeAuditLog(String payload)  { return "AUDIT_OK: " + payload; }
}

/**
 * TaskRegistry exposes execute() for workers.
 */
public class TaskRegistry {
    public String execute(Task task) throws Exception {
        return TaskHandlerRegistry.handle(task);
    }
}

/**
 * ============================================================
 *   TASK QUEUE SYSTEM — Orchestration Service
 * ============================================================
 * Manages worker thread pool, task submission, and statistics.
 */
class TaskQueueService {

    private final PriorityTaskQueue queue;
    private final TaskRegistry      registry;
    private final List<Worker>      workers;
    private final ExecutorService   threadPool;
    private final AtomicInteger     totalSubmitted = new AtomicInteger(0);

    public TaskQueueService(int workerCount, int queueCapacity) {
        this.queue      = new PriorityTaskQueue(queueCapacity);
        this.registry   = new TaskRegistry();
        this.workers    = new ArrayList<>();
        this.threadPool = Executors.newFixedThreadPool(workerCount);

        for (int i = 1; i <= workerCount; i++) {
            Worker w = new Worker("Worker-" + i, queue, registry);
            workers.add(w);
            threadPool.submit(w);
        }
        System.out.printf("%n  [SERVICE] Started with %d workers | Queue capacity: %d%n%n",
                workerCount, queueCapacity);
    }

    public void submit(Task task) throws InterruptedException {
        queue.enqueue(task);
        totalSubmitted.incrementAndGet();
    }

    public void printStats() {
        System.out.println("\n  ── WORKER STATISTICS ──────────────────────────────");
        int totalDone = 0, totalFailed = 0;
        for (Worker w : workers) {
            System.out.printf("  %-12s  Completed: %3d  |  Failed: %3d%n",
                    w.getWorkerId(), w.getTasksCompleted(), w.getTasksFailed());
            totalDone   += w.getTasksCompleted();
            totalFailed += w.getTasksFailed();
        }
        System.out.println("  ────────────────────────────────────────────────────");
        System.out.printf("  Total Submitted: %d | Completed: %d | Failed: %d | In Queue: %d%n%n",
                totalSubmitted.get(), totalDone, totalFailed, queue.size());
    }

    public void gracefulShutdown() throws InterruptedException {
        System.out.println("\n  [SERVICE] Shutting down — waiting for queue to drain...");
        while (!queue.isEmpty()) Thread.sleep(200);
        queue.shutdown();
        threadPool.shutdown();
        threadPool.awaitTermination(5, TimeUnit.SECONDS);
        System.out.println("  [SERVICE] All workers stopped.");
        printStats();
    }
}
