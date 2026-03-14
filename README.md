# ⚙️ Distributed Task Queue System

**Author:** Sushant Feria | Bennett University | B.Tech CSE  
**Built for:** JP Morgan Summer Internship Application  
**Tech Stack:** Java 17, Multithreading, Concurrency, PriorityQueue, ReentrantLock

---

## 🎯 What This Project Does

A multi-threaded task queue system that models how JP Morgan processes millions of financial transactions and background jobs concurrently — with priority scheduling, retry logic, and graceful shutdown.

---

## 🧠 Concurrency Concepts Demonstrated

| Concept | Implementation |
|---|---|
| Producer-Consumer Pattern | `PriorityTaskQueue` with `ReentrantLock` + `Condition` |
| Thread-safe counters | `AtomicInteger` (lock-free CAS operations) |
| Priority Scheduling | `PriorityQueue<Task>` — HIGH > MEDIUM > LOW |
| Exponential Backoff | Retry delay = `500ms × retryCount` |
| Graceful Shutdown | `signalAll()` wakes all blocked workers cleanly |
| Thread Pool | `Executors.newFixedThreadPool()` |

---

## 🗂️ Project Structure

```
src/
└── main/java/com/jpmorgan/taskqueue/
    ├── Main.java                              ← Entry point + demo scenario
    ├── model/
    │   └── Task.java                          ← Task entity with Priority/Status enums
    ├── queue/
    │   └── PriorityTaskQueue.java             ← Thread-safe priority queue (CORE)
    ├── worker/
    │   └── Worker.java                        ← Consumer thread with retry logic
    └── service/
        └── TaskQueueService.java              ← Task handlers + orchestration
```

---

## 🔄 How the Queue Works

```
Producer (Main) ──enqueue()──▶ PriorityTaskQueue ──dequeue()──▶ Worker-1
                                                  ──dequeue()──▶ Worker-2
                                                  ──dequeue()──▶ Worker-3

HIGH priority tasks always dequeued before MEDIUM and LOW.
If queue empty → Worker.await() — no busy waiting, OS wakes on signal.
On failure → exponential backoff → re-enqueue (max 3 retries).
```

---

## 💡 Task Types (Financial Workloads)

| Task Type | Priority | Description |
|---|---|---|
| `PAYMENT` | HIGH | Settle financial transactions |
| `RISK_CHECK` | HIGH | Real-time fraud/risk scoring |
| `REPORT_GEN` | MEDIUM | Daily P&L and portfolio reports |
| `EMAIL_ALERT` | MEDIUM | Compliance notifications |
| `AUDIT_LOG` | LOW | System audit trail writes |

---

## 🚀 How to Run

```bash
javac -d out src/main/java/com/jpmorgan/taskqueue/**/*.java src/main/java/com/jpmorgan/taskqueue/*.java
java -cp out com.jpmorgan.taskqueue.Main
```

---

## 📊 Sample Output

```
  [QUEUE] ✚ Enqueued  [A1B2C3D4] PAYMENT    HIGH     PENDING    retries=0  |  queue: 1/50
  [Worker-1] ▶ Processing: A1B2C3D4
  [Worker-2] ▶ Processing: E5F6G7H8
  [Worker-1] ✔ Completed: A1B2C3D4  |  Result: TXN-4F2A1B SETTLED  |  Time: 312ms
  [Worker-2] ✘ Failed: E5F6G7H8 — scheduling retry #1
  [QUEUE] ↺  Retry #1 for task E5F6G7H8
```

---

*Built with Java · Demonstrates OS-level concurrency patterns used in financial systems at scale*
