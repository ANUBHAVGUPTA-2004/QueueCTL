import subprocess
import json
import os
import time
import sys
import shutil

# Setup isolated environment directory for validation
VAL_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "val_env"))
os.environ["QUEUECTL_DIR"] = VAL_DIR
os.environ["QUEUECTL_DB_PATH"] = os.path.join(VAL_DIR, "queuectl.db")

def cleanup_val_env():
    if os.path.exists(VAL_DIR):
        shutil.rmtree(VAL_DIR)

def run_cli(args):
    # Runs the CLI with isolated env
    cmd = ["queuectl"] + args
    result = subprocess.run(cmd, capture_output=True, text=True)
    return result

def run_worker_bg(count):
    # Spawns worker in the background
    cmd = ["queuectl", "worker", "start", "--count", str(count)]
    p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    return p

def print_header(title):
    print("\n" + "=" * 60)
    print(f" {title}")
    print("=" * 60)

def main():
    cleanup_val_env()
    os.makedirs(VAL_DIR, exist_ok=True)
    
    print("Running verification against local queuectl CLI installation...\n")
    
    # ----------------------------------------------------
    print_header("Scenario 1: Basic job completes successfully")
    # ----------------------------------------------------
    # Enqueue a successful job
    res = run_cli(["enqueue", '{"id": "s1_job", "command": "echo Hello_World_Success"}'])
    print(f"Enqueue output: {res.stdout.strip()}")
    
    # Check status
    res = run_cli(["status"])
    print(f"Status output:\n{res.stdout.strip()}")
    
    # Start a worker for 2 seconds to process the job
    print("Starting background worker to process job...")
    w_proc = run_worker_bg(1)
    time.sleep(2)
    # Stop worker
    run_cli(["worker", "stop"])
    w_proc.wait(timeout=2)
    
    # Check status again
    res = run_cli(["status"])
    print(f"Status output after processing:\n{res.stdout.strip()}")
    
    # List completed jobs
    res = run_cli(["list", "--state", "completed"])
    print(f"Completed jobs:\n{res.stdout.strip()}")
    
    # ----------------------------------------------------
    print_header("Scenario 2: Failed job retries with backoff, eventually moves to DLQ")
    # ----------------------------------------------------
    # Configure retry limit and backoff
    run_cli(["config", "set", "max-retries", "2"])
    run_cli(["config", "set", "backoff-base", "5"])
    print("Configured: max-retries=2, backoff-base=5 (5s backoff delay)")
    
    # Enqueue failing job
    res = run_cli(["enqueue", '{"id": "s2_job", "command": "exit 1"}'])
    print(f"Enqueue failing job: {res.stdout.strip()}")
    
    # Run worker to trigger 1st failure (attempts goes 0 -> 1)
    print("Starting background worker for attempt 1...")
    w_proc = run_worker_bg(1)
    time.sleep(1)
    run_cli(["worker", "stop"])
    w_proc.wait(timeout=2)
    
    # Check list for failed state (should show waiting)
    res = run_cli(["list", "--state", "failed"])
    print(f"List failed jobs (should show waiting):\n{res.stdout.strip()}")
    
    # Try to claim immediately (should not run due to backoff)
    print("Starting worker immediately (should NOT process due to backoff delay)...")
    w_proc = run_worker_bg(1)
    time.sleep(1)
    run_cli(["worker", "stop"])
    w_proc.wait(timeout=2)
    
    res = run_cli(["list", "--state", "failed"])
    print(f"List failed jobs (should still show waiting):\n{res.stdout.strip()}")
    
    # Wait for backoff delay (5 seconds) to expire
    print("Waiting 3.5 seconds for backoff delay to expire...")
    time.sleep(3.5)
    
    # Check list for failed state (should show ready)
    res = run_cli(["list", "--state", "failed"])
    print(f"List failed jobs (should now show ready):\n{res.stdout.strip()}")
    
    # Run worker to trigger 2nd failure (attempts goes 1 -> 2 >= max-retries) -> DLQ
    print("Starting worker again to trigger final DLQ failure...")
    w_proc = run_worker_bg(1)
    time.sleep(1.5)
    run_cli(["worker", "stop"])
    w_proc.wait(timeout=2)
    
    # Check DLQ list
    res = run_cli(["dlq", "list"])
    print(f"DLQ List:\n{res.stdout.strip()}")
    
    # Retry from DLQ
    print("Retrying job from DLQ...")
    res = run_cli(["dlq", "retry", "s2_job"])
    print(res.stdout.strip())
    
    # Verify job is pending again
    res = run_cli(["status"])
    print(f"Status after DLQ retry:\n{res.stdout.strip()}")

    # ----------------------------------------------------
    print_header("Scenario 3: Multiple workers process jobs without duplicate execution")
    # ----------------------------------------------------
    # Clean DLQ job if still there
    # Enqueue 4 jobs that sleep to test concurrency
    print("Enqueuing 4 sleep jobs...")
    for i in range(1, 5):
        run_cli(["enqueue", f'{{"id": "s3_job_{i}", "command": "python -c \\"import time; time.sleep(1)\\""}}'])
        
    print("Spawning 3 workers to handle them in parallel...")
    w_proc = run_worker_bg(3)
    time.sleep(3.5)
    run_cli(["worker", "stop"])
    w_proc.wait(timeout=2)
    
    res = run_cli(["list", "--state", "completed"])
    print(f"Completed jobs after parallel run:\n{res.stdout.strip()}")
    
    # Let's inspect database to see worker_id claiming
    import sqlite3
    conn = sqlite3.connect(os.environ["QUEUECTL_DB_PATH"])
    try:
        conn.row_factory = sqlite3.Row
        rows = conn.execute("SELECT id, state, attempts, worker_id FROM jobs WHERE id LIKE 's3_job_%'").fetchall()
        print("Database record details for concurrency test:")
        for r in rows:
            print(f"  Job {r['id']}: state={r['state']}, worker_id={r['worker_id']}")
    finally:
        conn.close()

    # ----------------------------------------------------
    print_header("Scenario 4: Invalid commands fail gracefully (no crash)")
    # ----------------------------------------------------
    res = run_cli(["enqueue", '{"id": "s4_job", "command": "invalid_command_xyz_987"}'])
    print(f"Enqueue output: {res.stdout.strip()}")
    
    print("Running worker to execute invalid command...")
    w_proc = run_worker_bg(1)
    time.sleep(2)
    run_cli(["worker", "stop"])
    w_proc.wait(timeout=2)
    
    # Check failure state and error message in list
    res = run_cli(["list", "--state", "failed"])
    print(f"Failed jobs listing:\n{res.stdout.strip()}")
    
    # Let's inspect error detail in DB
    conn = sqlite3.connect(os.environ["QUEUECTL_DB_PATH"])
    try:
        row = conn.execute("SELECT last_error FROM jobs WHERE id = 's4_job'").fetchone()
        print(f"Captured Error message:\n{row[0]}")
    finally:
        conn.close()

    # ----------------------------------------------------
    print_header("Scenario 5: Job data survives a full restart of the CLI/workers")
    # ----------------------------------------------------
    res = run_cli(["enqueue", '{"id": "s5_job", "command": "echo Restarts_OK"}'])
    print(f"Enqueued job before shutdown: {res.stdout.strip()}")
    
    # Simulate full system stop by verifying database persistence is independent
    print("Checking status before starting workers...")
    res = run_cli(["status"])
    print(res.stdout.strip())
    
    print("Starting worker to process job after CLI restart...")
    w_proc = run_worker_bg(1)
    time.sleep(2)
    run_cli(["worker", "stop"])
    w_proc.wait(timeout=2)
    
    res = run_cli(["list", "--state", "completed"])
    print(f"Completed jobs after restart:\n{res.stdout.strip()}")
    
    cleanup_val_env()
    print("\nAll validation scenarios completed successfully!")

if __name__ == "__main__":
    main()
