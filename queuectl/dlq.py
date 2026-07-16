import datetime
from queuectl.db import get_db_connection

def list_dead_jobs():
    """
    List all jobs currently in the Dead Letter Queue (state = 'dead').
    """
    conn = get_db_connection()
    try:
        rows = conn.execute(
            "SELECT * FROM jobs WHERE state = 'dead' ORDER BY updated_at DESC"
        ).fetchall()
        return [dict(row) for row in rows]
    finally:
        conn.close()

def retry_dead_job(job_id: str) -> bool:
    """
    Re-enqueue a dead job by transitioning it to pending, resetting attempts,
    and clearing error details.
    """
    now = datetime.datetime.now(datetime.timezone.utc).isoformat()
    conn = get_db_connection()
    try:
        with conn:
            cursor = conn.execute(
                """
                UPDATE jobs
                SET state = 'pending', attempts = 0, worker_id = NULL, next_retry_at = NULL, last_error = NULL, updated_at = ?
                WHERE id = ? AND state = 'dead'
                """,
                (now, job_id)
            )
            return cursor.rowcount > 0
    finally:
        conn.close()
