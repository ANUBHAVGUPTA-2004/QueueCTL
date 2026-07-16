# QueueCTL — CLI-Based Background Job Queue System

QueueCTL is a minimal, production-grade command-line interface (CLI) background job queue system. It manages background processes, handles transient failures with exponential backoff retries, and permanently isolates unrecoverable jobs in a Dead Letter Queue (DLQ).

---

## Demo Video
[Watch the CLI demo here](DEMO_LINK_HERE)

---

## 1. Setup Instructions

### Prerequisites
- Python 3.11 or higher
- `pip`

### Step 1: Install external dependencies
Install necessary packages listed in `requirements.txt`:
```bash
pip install -r requirements.txt
```

### Step 2: Install QueueCTL locally in editable mode
```bash
pip install -e .
```
This registers the global CLI command `queuectl` in your Python environment's path.

---

## 2. Usage Examples (with Real Example Outputs)

### Enqueueing a Job
Add a new task using a JSON string:
```bash
queuectl enqueue '{"id":"job1","command":"echo hello"}'
```
**Output:**
```
Enqueued job 'job1' with command: 'echo hello'
```

### Starting Worker Processes
Spawn N parallel worker processes:
```bash
queuectl worker start --count 1
```
**Output:**
```
[2026-07-16 19:45:03,172] [Worker 20344] INFO: Spawning 1 worker processes...
[2026-07-16 19:45:03,183] [Worker 20344] INFO: All 1 workers spawned. Waiting for execution. Press Ctrl+C to stop.
[2026-07-16 19:45:03,248] [Worker 20248] INFO: Worker worker_0_c27c3bee started.
[2026-07-16 19:45:03,260] [Worker 20248] INFO: Claimed job job1: 'echo hello'
[2026-07-16 19:45:03,287] [Worker 20248] INFO: Job job1 completed successfully.
```

### Stopping Worker Processes
Request graceful shutdown of active workers:
```bash
queuectl worker stop
```
**Output:**
```
Graceful shutdown requested for all workers.
```

### Displaying Queue Status
Get system state and aggregated job statistics:
```bash
queuectl status
```
**Output:**
```
=== Configuration ===
max_retries: 3
backoff_base: 2
poll_interval_seconds: 1

=== Job Counts ===
pending   : 0
processing: 0
completed : 1
failed    : 0
dead      : 0

=== Workers ===
Active workers (processing jobs): 0
Worker System Status: STOP REQUESTED
```

### Listing Jobs
Filter and print jobs:
```bash
queuectl list --state completed
```
**Output:**
```
ID                                   | State      | Attempts | Command                        | Updated At
----------------------------------------------------------------------------------------------------
job1                                 | completed  | 1        | echo hello                     | 2026-07-16T14:15:03.289328+00:00
```

### Managing the Dead Letter Queue (DLQ)
- **Show dead jobs:**
```bash
queuectl dlq list
```
**Output:**
```
ID                                   | Attempts | Command                        | Last Error
----------------------------------------------------------------------------------------------------
job2                                 | 3        | exit 1                         | Command failed with exit code 1. Stderr:
```

- **Re-enqueue a dead job:**
```bash
queuectl dlq retry job2
```
**Output:**
```
Successfully re-enqueued job 'job2' from DLQ.
```

- **Configure Settings:**
```bash
queuectl config set max-retries 3
```
**Output:**
```
Config updated: max-retries = 3
```

---

## 3. Architecture Overview

QueueCTL uses a decoupled client-worker architecture backed by a transactional relational storage engine:

- **Command Line Client (`cli.py`):** User entry point built using Click. It parses options, validates formats, and performs direct writes (enqueueing) or reads (status, list) in the SQLite database.
- **SQLite Database (`db.py` & `job.py`):** Acts as the central state coordinator. It uses WAL (Write-Ahead Logging) mode and busy timeout handles to permit high-frequency concurrent writes and locks from multiple workers safely without database lockups.
- **Worker Daemon (`worker.py`):** Processes queue tasks. Spawns true parallel child workers using Python's `multiprocessing` library to bypass the Global Interpreter Lock (GIL).
- **Subprocess Command Executor (`worker.py`):** Spawns separate shell processes using `subprocess.run(shell=True)` to execute arbitrary command strings, capture stdout/stderr, and track exit status.
- **Exponential Backoff Calculator (`backoff.py`):** Calculates exponential schedules ($delay = base^{attempts}$) to delay retries for transient failures.

---

## 4. Assumptions & Trade-offs

### Assumptions
1. **Shell Availability:** The commands enqueued are assumed to run in the default shell of the host operating system (e.g. `cmd.exe` or `powershell.exe` on Windows, `/bin/sh` or `/bin/bash` on Linux/Unix).
2. **Single Database Node:** The database path defaults to `~/.queuectl/queuectl.db`. Concurrency is bounded by the file-system access of a single machine.
3. **UTC Timestamps:** All state transitions and timestamps are calculated in ISO 8601 UTC format to prevent timezone calculation errors.

### Trade-offs
1. **SQLite over Redis/RabbitMQ:** SQLite was chosen because it requires **zero installation** or administrative daemon setup (a prerequisite of Redis or RabbitMQ). While SQLite handles concurrent worker polling, it does not scale horizontally across multiple database physical server nodes.
2. **Database Polling over WebSockets/Sockets:** Workers query the database periodically (`poll_interval_seconds`). This introduces a tiny delay between a job being enqueued and it being started, but avoids keeping open TCP socket connections or complex message broker networking protocols.
3. **Database-Controlled Graceful Shutdown:** Graceful remote stops rely on updating a DB control flag that workers query on poll. This works cross-platform (especially on Windows where SIGINT/SIGTERM delivery to detached processes is restricted) at the cost of a worker waiting for its current job to finish before detecting the exit signal.
4. **PID Reuse in Stuck-Job Recovery:** Stuck-job recovery uses OS-level PID liveness checks (`os.kill(pid, 0)` on Unix, `tasklist` on Windows). This has a small theoretical risk of PID reuse — if a worker crashes and the OS later reassigns its PID to an unrelated process before the sweep runs, the job could remain incorrectly marked as 'processing'. In practice this window is extremely small. A more robust production approach would use a heartbeat timestamp (`updated_at` staleness threshold) instead of/alongside PID checks.

---

## 5. Bonus Features Implemented

QueueCTL includes several production-grade bonus features beyond the core job queue requirements:

1. **Job Output Logging:** Captures and stores both `stdout` and `stderr` outputs for every executed job.
   - *Example:* `queuectl logs log_check_job`
2. **System & Execution Metrics:** Computes queue job counts, average execution time, retry rates, and DLQ rates dynamically.
   - *Example:* `queuectl metrics`
3. **Execution Timeouts:** Terminates commands (and all child processes in their process tree) if they run longer than configured limits.
   - *Example:* `queuectl enqueue '{"id":"job1","command":"sleep 60","timeout_seconds":5}'`
4. **Scheduled/Delayed Jobs:** Delays job eligibility until a specified future ISO 8601 timestamp.
   - *Example:* `queuectl enqueue '{"id":"job1","command":"echo hi","run_at":"2026-07-17T10:00:00Z"}'`
5. **Job Priority:** Enforces priority queue ordering (higher priority numbers processed first; ties broken in FIFO order).
   - *Example:* `queuectl enqueue '{"id":"job1","command":"echo hi","priority":10}'`

---

## 6. Testing Instructions

### Run Automated Unit/Integration Tests
Execute the pytest suite covering concurrency, state machines, and backoff math:
```bash
pytest
```

### Run Scripted Production Validation
To verify all 5 checklist scenarios (success, failure + DLQ retry, concurrency locking, invalid commands, and restart persistence) on the actual CLI binary, run:
```bash
python run_validation.py
```
This isolates validation state in a temporary directory `val_env/` to avoid polluting your home directory configuration.
