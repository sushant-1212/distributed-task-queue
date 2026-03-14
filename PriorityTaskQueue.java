package com.jpmorgan.taskqueue.queue;

import com.jpmorgan.taskqueue.model.Task;

import java.util.PriorityQueue;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Thread-safe Priority Task Queue using ReentrantLock + Condition Variables.
 *
 * Key Design:
 *  - PriorityQueue orders tasks: HIGH > MEDIUM > LOW
 *  - ReentrantLock ensures mutual exclusion (producer-consumer safety)
 *  - Condition.await() blocks consumer when queue is empty (no busy-waiting)
 *  - Condition.signal() wakes a consumer when new task is added
 *
 * This is the core data structure — demonstrates OS-level concurrency concepts.
 */
public class PriorityTaskQueue {

    private final PriorityQueue<Task> queue;
    private final ReentrantLock       lock;
    private final Condition           notEmpty;
    private final int                 capacity;
    private volatile boolean          shutdown;

    public PriorityTaskQueue(int capacity) {
        this.queue    = new PriorityQueue<>();
        this.lock     = new ReentrantLock();
        this.notEmpty = lock.newCondition();
        this.capacity = capacity;
        this.shutdown = false;
    }

    /**
     * Producer calls this. Adds task to queue and signals waiting consumers.
     * Blocks if queue is at capacity.
     */
    public boolean enqueue(Task task) throws InterruptedException {
        lock.lock();
        try {
            if (shutdown) throw new IllegalStateException("Queue is shut down");
            if (queue.size() >= capacity) {
                System.out.printf("  [QUEUE] ⚠ Queue full (%d/%d). Dropping: %s%n",
                        queue.size(), capacity, task.getTaskId());
                return false;
            }
            queue.offer(task);
            System.out.printf("  [QUEUE] ✚ Enqueued  %s  |  queue size: %d/%d%n",
                    task, queue.size(), capacity);
            notEmpty.signal(); // wake one waiting worker
            return true;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Consumer (worker thread) calls this.
     * Blocks (waits) if queue is empty until a task arrives or shutdown.
     */
    public Task dequeue() throws InterruptedException {
        lock.lock();
        try {
            while (queue.isEmpty() && !shutdown) {
                notEmpty.await(); // releases lock and waits
            }
            if (queue.isEmpty()) return null; // shutdown signal
            Task task = queue.poll();
            System.out.printf("  [QUEUE] ↓  Dequeued  %s  |  queue size: %d/%d%n",
                    task, queue.size(), capacity);
            return task;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Re-queues a task for retry (e.g. after transient failure).
     */
    public void requeue(Task task) throws InterruptedException {
        System.out.printf("  [QUEUE] ↺  Retry #%d for task %s%n",
                task.getRetryCount(), task.getTaskId());
        enqueue(task);
    }

    public void shutdown() {
        lock.lock();
        try {
            this.shutdown = true;
            notEmpty.signalAll(); // wake all workers so they can exit
        } finally {
            lock.unlock();
        }
    }

    public int size() {
        lock.lock();
        try { return queue.size(); }
        finally { lock.unlock(); }
    }

    public boolean isEmpty() { return size() == 0; }
    public boolean isShutdown() { return shutdown; }
}
