package com.jpmorgan.taskqueue.model;

import java.time.LocalDateTime;
import java.util.UUID;

/**
 * Represents a unit of work in the distributed task queue.
 * Implements Comparable for priority-based ordering.
 */
public class Task implements Comparable<Task> {

    public enum Priority { HIGH, MEDIUM, LOW }
    public enum Status   { PENDING, IN_PROGRESS, COMPLETED, FAILED, RETRYING }

    private final String  taskId;
    private final String  taskType;
    private final String  payload;
    private final Priority priority;
    private Status        status;
    private int           retryCount;
    private final int     maxRetries;
    private final LocalDateTime createdAt;
    private LocalDateTime startedAt;
    private LocalDateTime completedAt;
    private String        result;
    private String        errorMessage;

    public Task(String taskType, String payload, Priority priority) {
        this.taskId     = UUID.randomUUID().toString().substring(0, 8).toUpperCase();
        this.taskType   = taskType;
        this.payload    = payload;
        this.priority   = priority;
        this.status     = Status.PENDING;
        this.retryCount = 0;
        this.maxRetries = 3;
        this.createdAt  = LocalDateTime.now();
    }

    @Override
    public int compareTo(Task other) {
        // Higher priority = dequeued first
        return this.priority.ordinal() - other.priority.ordinal();
    }

    public void markInProgress() {
        this.status    = Status.IN_PROGRESS;
        this.startedAt = LocalDateTime.now();
    }

    public void markCompleted(String result) {
        this.status      = Status.COMPLETED;
        this.result      = result;
        this.completedAt = LocalDateTime.now();
    }

    public void markFailed(String error) {
        this.errorMessage = error;
        if (retryCount < maxRetries) {
            this.status = Status.RETRYING;
            this.retryCount++;
        } else {
            this.status = Status.FAILED;
        }
    }

    public long getProcessingTimeMs() {
        if (startedAt == null || completedAt == null) return -1;
        return java.time.Duration.between(startedAt, completedAt).toMillis();
    }

    public boolean canRetry() { return retryCount < maxRetries && status == Status.RETRYING; }

    // Getters
    public String   getTaskId()      { return taskId; }
    public String   getTaskType()    { return taskType; }
    public String   getPayload()     { return payload; }
    public Priority getPriority()    { return priority; }
    public Status   getStatus()      { return status; }
    public int      getRetryCount()  { return retryCount; }
    public int      getMaxRetries()  { return maxRetries; }
    public String   getResult()      { return result; }
    public String   getErrorMessage(){ return errorMessage; }

    @Override
    public String toString() {
        return String.format("[%s] %-12s %-8s %-10s retries=%d",
                taskId, taskType, priority, status, retryCount);
    }
}
