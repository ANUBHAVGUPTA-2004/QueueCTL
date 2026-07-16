# Architecture and Technical Design — QueueCTL

This document describes the in-depth architectural design, database locking mechanics, process models, and design decisions behind QueueCTL.

---

## 1. System Architecture Diagram

```mermaid
graph TD
    CLI[Click CLI Entrypoint] --> DB[(SQLite Database)]
    CLI --> ConfigFile[config.json]
    
    subgraph Process Manager
        Parent[Parent Worker Process]
    end
    
    CLI -- Spawns --> Parent
    
    subgraph Parallel Workers
        W1[Worker Process 1]
        W2[Worker Process 2]
        W3[Worker Process 3]
    end
    
    Parent -- Manages -- Spawn/Join --> W1
    Parent -- Manages -- Spawn/Join --> W2
    Parent -- Manages -- Spawn/Join --> W3
    
    W1 --> DB
    W2 --> DB
    W3 --> DB
    
    W1 --> Sub1[Subprocess: shell command]
    W2 --> Sub2[Subprocess: shell command]
    W3 --> Sub3[Subprocess: shell command]
```

---

## 2. Job Lifecycle State Machine

```mermaid
stateDiagram-v2
    [*] --> pending : Enqueue
    pending --> processing : Claimed by Worker (Atomic Lock)
    processing --> completed : Exit Code 0 (Success)
    completed --> [*]
    
    processing --> failed : Exit Code != 0 and Attempts < Max
    failed --> pending : After Backoff Delay
    
    processing --> dead : Exit Code != 0 and Attempts >= Max (DLQ)
    dead --> pending : DLQ Retry (Resets attempts)
```

---

## 3. Database Schema Design

QueueCTL relies on a single SQLite file containing three primary tables:

### `jobs` Table
Stores all tasks, parameters, execution states, and audit trails.
- `id` (TEXT PRIMARY KEY): Unique identifier.
- `command` (TEXT): The shell command line to run.
- `state` (TEXT CHECK constraint): `'pending'`, `'processing'`, `'completed'`, `'failed'`, or `'dead'`.
- `attempts` (INTEGER): Number of times the job has been executed.
- `max_retries` (INTEGER): The limit of execution attempts.
- `created_at` (TEXT): ISO 8601 creation timestamp.
- `updated_at` (TEXT): ISO 8601 modification timestamp.
- `worker_id` (TEXT NULLABLE): Matches the unique identifier of the claiming worker process.
- `next_retry_at` (TEXT NULLABLE): Scheduling timestamp for failed retry delay.
- `last_error` (TEXT NULLABLE): Stderr output or exit code stack trace.

### `config` Table
Maintains configuration flags in sync with the configuration file.
- `key` (TEXT PRIMARY KEY)
- `value` (TEXT)

### `worker_control` Table
Provides cross-process communication between CLI controllers and active background processes.
- `key` (TEXT PRIMARY KEY): e.g., `'stop_requested'`
- `value` (TEXT): e.g., `'0'` or `'1'`

---

## 4. Concurrency and Locking Strategy

### Atomic Claim Query
To support multiple parallel workers checking and claiming jobs concurrently without duplicate executions, QueueCTL uses a single transaction-safe atomic query:

```sql
UPDATE jobs
SET state = 'processing', worker_id = ?, updated_at = ?
WHERE id = (
  SELECT id FROM jobs
  WHERE state = 'pending' AND (next_retry_at IS NULL OR next_retry_at <= ?)
  ORDER BY created_at
  LIMIT 1
)
AND state = 'pending';
```

### Locking Mechanics in SQLite:
1. **Write Transaction Lock:** SQLite locks the database file when starting a write transaction. Under standard settings, this prevents any other processes from writing simultaneously.
2. **Subquery Evaluation:** The subquery selects the oldest eligible `'pending'` job.
3. **Atomic State Transition:** The outer `UPDATE` sets the state of that single job to `'processing'` and links it to the unique `worker_id`.
4. **Re-evaluation on Blocked Writes:** If multiple workers request a claim concurrently, their SQL queries are serialized by SQLite. Once the first worker releases the lock, the second worker's subquery will run. Because the first job is no longer `'pending'`, the second worker will select the *next* oldest pending job, preventing double-processing.
5. **Write-Ahead Logging (WAL):** We enable WAL mode (`PRAGMA journal_mode=WAL;`), allowing reader connections to read the database while another connection is writing.
6. **Busy Timeout Handling:** We apply a busy timeout (`PRAGMA busy_timeout=30000;`). If the database is locked, a worker will wait for up to 30 seconds for the lock to clear, eliminating locking contention exceptions.

---

## 5. Graceful Shutdown & Signaling

### parent-Worker Coordination
- Workers run in separate processes to bypass the Python GIL and achieve true parallelism.
- When `Ctrl+C` is pressed in the terminal console group:
  - Both the parent process and all child worker processes receive a `SIGINT` signal automatically from the OS.
  - The custom worker signal handler sets a local variable `shutdown_flag = True`.
  - The worker loop does not check or claim any new jobs.
  - Any job that was already `'processing'` is allowed to run to completion. Once finished, its database status is updated, and the process exits.
- Remote control shutdown (`queuectl worker stop`):
  - Sets the database value `stop_requested` to `'1'` in the `worker_control` table.
  - On each polling cycle, workers check this database flag. If set, they exit the polling loop and terminate.
