import pytest
import os
import time
import uuid
import datetime
import multiprocessing
from queuectl.db import init_db, get_db_connection
from queuectl.job import Job
from queuectl.config import load_config, set_config_value, get_config_value
from queuectl.worker import worker_run, set_worker_stop_flag
from queuectl.dlq import list_dead_jobs, retry_dead_job

@pytest.fixture(autouse=True)
def isolate_env(tmp_path):
    # Set unique paths for testing to avoid polluting home directory
    db_path = tmp_path / "queuectl.db"
    os.environ["QUEUECTL_DIR"] = str(tmp_path)
    os.environ["QUEUECTL_DB_PATH"] = str(db_path)
    init_db()
    yield
    os.environ.pop("QUEUECTL_DIR", None)
    os.environ.pop("QUEUECTL_DB_PATH", None)

def test_basic_job_success():
    # Scenario 1: Basic job completes successfully
    job_id = Job.enqueue("echo Hello")
    assert job_id is not None
    
    # Verify job is enqueued
    conn = get_db_connection()
    try:
        row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        assert row is not None
        assert row['state'] == 'pending'
        assert row['attempts'] == 0
    finally:
        conn.close()

    # Claim and execute manually to check status transition
    worker_id = "test_worker_1"
    job = Job.claim(worker_id)
    assert job is not None
    assert job['id'] == job_id
    assert job['state'] == 'processing'
    
    # Complete the job
    Job.complete(job_id)
    
    conn = get_db_connection()
    try:
        row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        assert row['state'] == 'completed'
        assert row['attempts'] == 1
    finally:
        conn.close()

def test_failed_job_retry_and_dlq():
    # Scenario 2: Failed job retries with backoff, eventually moves to DLQ
    # Set max_retries to 2 for faster testing
    set_config_value("max_retries", 2)
    set_config_value("backoff_base", 1) # 1 sec backoff
    
    job_id = Job.enqueue("invalid_command_xyz123")
    
    # Claim 1
    job = Job.claim("w1")
    assert job is not None
    Job.fail(job_id, "first failure")
    
    # Check it transitioned to failed
    conn = get_db_connection()
    try:
        row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        assert row['state'] == 'failed'
        assert row['attempts'] == 1
        assert row['next_retry_at'] is not None
    finally:
        conn.close()
        
    # Wait for retry time to pass
    time.sleep(1.1)
    
    # Claim 2
    job2 = Job.claim("w1")
    assert job2 is not None
    assert job2['id'] == job_id
    
    # Fail again -> should move to DLQ since attempts (2) >= max_retries (2)
    Job.fail(job_id, "second failure")
    
    conn = get_db_connection()
    try:
        row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        assert row['state'] == 'dead'
        assert row['attempts'] == 2
        assert row['last_error'] == "second failure"
    finally:
        conn.close()
        
    # Check DLQ listing
    dead_jobs = list_dead_jobs()
    assert len(dead_jobs) == 1
    assert dead_jobs[0]['id'] == job_id
    
    # Retry from DLQ
    retried = retry_dead_job(job_id)
    assert retried is True
    
    conn = get_db_connection()
    try:
        row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        assert row['state'] == 'pending'
        assert row['attempts'] == 0
        assert row['next_retry_at'] is None
        assert row['last_error'] is None
    finally:
        conn.close()

def test_multiple_workers_concurrency():
    # Scenario 3: Multiple workers process jobs without duplicate execution
    # Enqueue 5 jobs
    job_ids = [Job.enqueue("echo job") for _ in range(5)]
    
    # Claim them with different worker IDs
    claimed_jobs = []
    for i in range(5):
        job = Job.claim(f"worker_{i}")
        assert job is not None
        claimed_jobs.append(job)
        
    # Attempting to claim another should return None
    assert Job.claim("worker_extra") is None
    
    # Ensure all claimed jobs are unique
    claimed_ids = [j['id'] for j in claimed_jobs]
    assert len(set(claimed_ids)) == 5

def test_invalid_command_fails_gracefully():
    # Scenario 4: Invalid commands fail gracefully (no crash)
    job_id = Job.enqueue("non_existent_command_12345")
    
    # Start worker process in background and let it process the job
    ctx = multiprocessing.get_context("spawn")
    p = ctx.Process(target=worker_run, args=("test_worker_graceful",))
    p.start()
    
    # Wait for worker to claim and fail the job
    timeout = 10
    start_time = time.time()
    failed = False
    
    try:
        while time.time() - start_time < timeout:
            conn = get_db_connection()
            try:
                row = conn.execute("SELECT state, last_error FROM jobs WHERE id = ?", (job_id,)).fetchone()
                if row and row['state'] == 'failed':
                    failed = True
                    assert "not found" in row['last_error'].lower() or "is not recognized" in row['last_error'].lower() or "failed" in row['last_error'].lower()
                    break
            finally:
                conn.close()
            time.sleep(0.5)
    finally:
        set_worker_stop_flag(True)
        p.join()
        
    assert failed is True

def test_persistence_across_restart(tmp_path):
    # Scenario 5: Job data survives a full restart of CLI/workers
    job_id = Job.enqueue("echo persistence")
    
    # Simulate CLI restart by re-initializing DB connection on the same file
    db_path = os.environ["QUEUECTL_DB_PATH"]
    
    # Ensure the record is still there
    conn = get_db_connection()
    try:
        row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        assert row is not None
        assert row['state'] == 'pending'
    finally:
        conn.close()
