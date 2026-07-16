import datetime
import uuid
from queuectl.db import get_db_connection
from queuectl.config import get_config_value
from queuectl.backoff import calculate_backoff_delay

class Job:
    @staticmethod
    def enqueue(command: str, job_id: str = None, max_retries: int = None, timeout_seconds: int = None, run_at: str = None, priority: int = 0):
        if not job_id:
            job_id = str(uuid.uuid4())
        
        if max_retries is None:
            max_retries = int(get_config_value("max_retries", 3))
            
        if timeout_seconds is None:
            timeout_seconds = int(get_config_value("timeout_seconds", 300))
            
        now = datetime.datetime.now(datetime.timezone.utc).isoformat()
        
        conn = get_db_connection()
        try:
            with conn:
                conn.execute(
                    """
                    INSERT INTO jobs (id, command, state, attempts, max_retries, created_at, updated_at, timeout_seconds, run_at, priority)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (job_id, command, 'pending', 0, max_retries, now, now, timeout_seconds, run_at, priority)
                )
        finally:
            conn.close()
        return job_id

    @staticmethod
    def claim(worker_id: str):
        now = datetime.datetime.now(datetime.timezone.utc).isoformat()
        conn = get_db_connection()
        try:
            with conn:
                # Sweep and recover jobs whose worker process has died unexpectedly
                import os
                cursor = conn.execute(
                    "SELECT id, state, worker_id, attempts, max_retries FROM jobs WHERE state = 'processing'"
                )
                processing_jobs = cursor.fetchall()
                for job in processing_jobs:
                    wid = job['worker_id']
                    if wid:
                        parts = wid.split('_pid_')
                        if len(parts) == 2 and parts[1].isdigit():
                            pid = int(parts[1])
                            alive = False
                            try:
                                if os.name == 'nt':
                                    import subprocess
                                    result = subprocess.run(
                                        ["tasklist", "/FI", f"PID eq {pid}"],
                                        capture_output=True,
                                        text=True,
                                        shell=False
                                    )
                                    alive = str(pid) in result.stdout
                                else:
                                    try:
                                        os.kill(pid, 0)
                                        alive = True
                                    except PermissionError:
                                        alive = True
                                    except OSError:
                                        alive = False
                            except Exception:
                                alive = False
                            
                            if not alive:
                                # Process is dead! Recover the job.
                                attempts = job['attempts'] + 1
                                max_retries = job['max_retries']
                                if attempts >= max_retries:
                                    conn.execute(
                                        """
                                        UPDATE jobs
                                        SET state = 'dead', attempts = ?, worker_id = NULL, updated_at = ?, last_error = 'Worker process died unexpectedly'
                                        WHERE id = ?
                                        """,
                                        (attempts, now, job['id'])
                                    )
                                else:
                                    conn.execute(
                                        """
                                        UPDATE jobs
                                        SET state = 'pending', attempts = ?, worker_id = NULL, updated_at = ?, next_retry_at = NULL, last_error = 'Worker process died unexpectedly'
                                        WHERE id = ?
                                        """,
                                        (attempts, now, job['id'])
                                    )

                # Transition failed jobs whose backoff delay has expired back to pending
                conn.execute(
                    """
                    UPDATE jobs
                    SET state = 'pending', updated_at = ?
                    WHERE state = 'failed' AND next_retry_at <= ?
                    """,
                    (now, now)
                )
                
                # Claim a pending job
                cursor = conn.execute(
                    """
                    UPDATE jobs
                    SET state = 'processing', worker_id = ?, updated_at = ?
                    WHERE id = (
                      SELECT id FROM jobs
                      WHERE state = 'pending' 
                        AND (next_retry_at IS NULL OR next_retry_at <= ?)
                        AND (run_at IS NULL OR run_at <= ?)
                      ORDER BY priority DESC, created_at ASC
                      LIMIT 1
                    )
                    AND state = 'pending';
                    """,
                    (worker_id, now, now, now)
                )
                
                if cursor.rowcount > 0:
                    row = conn.execute(
                        "SELECT * FROM jobs WHERE worker_id = ? AND state = 'processing'",
                        (worker_id,)
                    ).fetchone()
                    if row:
                        return dict(row)
        finally:
            conn.close()
        return None

    @staticmethod
    def complete(job_id: str, output: str = None):
        now = datetime.datetime.now(datetime.timezone.utc).isoformat()
        conn = get_db_connection()
        try:
            with conn:
                conn.execute(
                    """
                    UPDATE jobs
                    SET state = 'completed', attempts = attempts + 1, updated_at = ?, output = ?
                    WHERE id = ?
                    """,
                    (now, output, job_id)
                )
        finally:
            conn.close()

    @staticmethod
    def fail(job_id: str, error_msg: str, output: str = None):
        now_dt = datetime.datetime.now(datetime.timezone.utc)
        now = now_dt.isoformat()
        
        conn = get_db_connection()
        try:
            with conn:
                # Fetch job info
                row = conn.execute(
                    "SELECT attempts, max_retries FROM jobs WHERE id = ?",
                    (job_id,)
                ).fetchone()
                if not row:
                    return
                
                attempts = row['attempts'] + 1
                max_retries = row['max_retries']
                
                if attempts >= max_retries:
                    # Move to DLQ (state: dead)
                    conn.execute(
                        """
                        UPDATE jobs
                        SET state = 'dead', attempts = ?, updated_at = ?, last_error = ?, output = ?
                        WHERE id = ?
                        """,
                        (attempts, now, error_msg, output, job_id)
                    )
                else:
                    # Retry with exponential backoff (state: failed)
                    delay = calculate_backoff_delay(attempts)
                    next_retry_dt = now_dt + datetime.timedelta(seconds=delay)
                    next_retry_at = next_retry_dt.isoformat()
                    
                    conn.execute(
                        """
                        UPDATE jobs
                        SET state = 'failed', attempts = ?, updated_at = ?, next_retry_at = ?, last_error = ?, output = ?
                        WHERE id = ?
                        """,
                        (attempts, now, next_retry_at, error_msg, output, job_id)
                    )
        finally:
            conn.close()
