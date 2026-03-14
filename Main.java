package com.jpmorgan.taskqueue;

import com.jpmorgan.taskqueue.model.Task;
import com.jpmorgan.taskqueue.model.Task.Priority;
import com.jpmorgan.taskqueue.queue.PriorityTaskQueue;
import com.jpmorgan.taskqueue.service.TaskRegistry;
import com.jpmorgan.taskqueue.worker.Worker;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * ============================================================
 *   DISTRIBUTED TASK QUEUE SYSTEM
 *   Author  : Sushant Feria
 *   Purpose : JP Morgan Summer Internship Project
 *   Tech    : Java, Multithreading, Concurrency, PriorityQueue
 * ============================================================
 *
 * Demonstrates:
 *  - Producer-Consumer pattern with ReentrantLock + Condition Variables
 *  - Priority-based task scheduling (HIGH > MEDIUM > LOW)
 *  - Thread-safe operations with AtomicInteger (no synchronized)
 *  - Exponential backoff retry logic
 *  - Graceful shutdown with drain guarantee
 *  - Simulated financial task types: PAYMENT, RISK_CHECK, AUDIT_LOG
 */
public class Main {

    public static void main(String[] args) throws InterruptedException {
        printBanner();

        // Setup: 3 workers, queue capacity 50
        int WORKERS  = 3;
        int CAPACITY = 50;

        PriorityTaskQueue queue    = new PriorityTaskQueue(CAPACITY);
        TaskRegistry      registry = new TaskRegistry();
        List<Worker>      workers  = new ArrayList<>();
        ExecutorService   pool     = Executors.newFixedThreadPool(WORKERS);

        // Start workers
        System.out.printf("  Starting %d worker threads...%n%n", WORKERS);
        for (int i = 1; i <= WORKERS; i++) {
            Worker w = new Worker("Worker-" + i, queue, registry);
            workers.add(w);
            pool.submit(w);
        }

        // --- Submit tasks (simulating financial workloads) ---
        System.out.println("  ── SUBMITTING TASKS ────────────────────────────────");

        // HIGH priority: payment and risk checks come first
        queue.enqueue(new Task("PAYMENT",    "TXN-HDFC-001 ₹50,000",   Priority.HIGH));
        queue.enqueue(new Task("RISK_CHECK", "ACCOUNT-9921-LARGE-TXN",  Priority.HIGH));
        queue.enqueue(new Task("PAYMENT",    "TXN-SBI-002 ₹1,20,000",   Priority.HIGH));

        // MEDIUM: reports and alerts
        queue.enqueue(new Task("REPORT_GEN", "DAILY_PNL_REPORT",        Priority.MEDIUM));
        queue.enqueue(new Task("EMAIL_ALERT","compliance@jpmorgan.com",  Priority.MEDIUM));
        queue.enqueue(new Task("REPORT_GEN", "PORTFOLIO_SUMMARY",        Priority.MEDIUM));

        // LOW: audit logs (background work)
        queue.enqueue(new Task("AUDIT_LOG",  "USER-LOGIN-4421",          Priority.LOW));
        queue.enqueue(new Task("AUDIT_LOG",  "CONFIG-CHANGE-DB-POOL",    Priority.LOW));
        queue.enqueue(new Task("AUDIT_LOG",  "SYSTEM-HEALTH-CHECK",      Priority.LOW));

        Thread.sleep(500);

        // Simulate burst of high-priority payments
        System.out.println("\n  ── BURST: 5 MORE HIGH-PRIORITY PAYMENTS ───────────");
        for (int i = 3; i <= 7; i++) {
            queue.enqueue(new Task("PAYMENT",
                    String.format("TXN-AXIS-%03d ₹%,d", i, (i * 15000)),
                    Priority.HIGH));
        }

        // Wait for queue to drain
        System.out.println("\n  [MAIN] Waiting for all tasks to complete...");
        while (!queue.isEmpty()) {
            Thread.sleep(300);
            System.out.printf("  [MAIN] Queue size: %d%n", queue.size());
        }
        Thread.sleep(1000); // let final tasks finish

        // Shutdown
        queue.shutdown();
        pool.shutdown();
        pool.awaitTermination(5, TimeUnit.SECONDS);

        // Final stats
        System.out.println("\n  ══ FINAL WORKER STATISTICS ════════════════════════");
        AtomicInteger totalDone   = new AtomicInteger(0);
        AtomicInteger totalFailed = new AtomicInteger(0);
        for (Worker w : workers) {
            System.out.printf("  %-12s  Completed: %3d  |  Failed: %3d%n",
                    w.getWorkerId(), w.getTasksCompleted(), w.getTasksFailed());
            totalDone.addAndGet(w.getTasksCompleted());
            totalFailed.addAndGet(w.getTasksFailed());
        }
        System.out.println("  ───────────────────────────────────────────────────");
        System.out.printf("  Total: %d completed, %d failed%n", totalDone.get(), totalFailed.get());
        System.out.println("\n  Built by Sushant Feria — JP Morgan Internship Project\n");
    }

    private static void printBanner() {
        System.out.println("╔═══════════════════════════════════════════════════╗");
        System.out.println("║   Distributed Task Queue System                  ║");
        System.out.println("║   Java Concurrency · Producer-Consumer Pattern   ║");
        System.out.println("║   JP Morgan Internship Project — Sushant Feria   ║");
        System.out.println("╚═══════════════════════════════════════════════════╝");
        System.out.println();
    }
}
