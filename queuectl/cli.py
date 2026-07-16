import click
import json
import datetime
from queuectl.db import get_db_connection, init_db
from queuectl.config import load_config, set_config_value, DEFAULT_CONFIG
from queuectl.job import Job

@click.group()
def cli():
    """QueueCTL — CLI-Based Background Job Queue System"""
    pass

@cli.command("enqueue")
@click.argument("json_str")
def enqueue(json_str):
    """
    Enqueue a new job.
    Accepts a JSON string representing the job e.g., '{"id": "job1", "command": "sleep 2"}'
    Can read from stdin if json_str is '-'
    """
    if json_str == '-':
        import sys
        json_str = sys.stdin.read()
    try:
        data = json.loads(json_str)
    except json.JSONDecodeError as e:
        raise click.BadParameter(f"Invalid JSON string: {e}")
        
    command = data.get("command")
    if not command:
        raise click.BadParameter("JSON must contain a 'command' key.")
        
    job_id = data.get("id")
    
    # Initialize DB if not already initialized
    init_db()
    
    timeout_seconds = data.get("timeout_seconds")
    if timeout_seconds is not None:
        try:
            timeout_seconds = int(timeout_seconds)
        except ValueError:
            raise click.BadParameter("timeout_seconds must be an integer.")
            
    priority = data.get("priority", 0)
    if priority is not None:
        try:
            priority = int(priority)
        except ValueError:
            raise click.BadParameter("priority must be an integer.")
            
    max_retries = data.get("max_retries")
    if max_retries is not None:
        try:
            max_retries = int(max_retries)
        except ValueError:
            raise click.BadParameter("max_retries must be an integer.")
            
    run_at = data.get("run_at")
    
    try:
        created_id = Job.enqueue(command, job_id=job_id, max_retries=max_retries, timeout_seconds=timeout_seconds, run_at=run_at, priority=priority)
        click.echo(f"Enqueued job '{created_id}' with command: '{command}'")
    except Exception as e:
        click.echo(f"Error enqueuing job: {e}", err=True)

@click.group("worker")
def worker_group():
    """Manage worker processes."""
    pass

@worker_group.command("start")
@click.option("--count", default=1, type=int, help="Number of worker processes to start.")
def worker_start(count):
    """Start N worker processes."""
    if count <= 0:
        raise click.BadParameter("Count must be greater than 0.")
    init_db()
    from queuectl.worker import start_workers
    try:
        start_workers(count)
    except Exception as e:
        click.echo(f"Error starting workers: {e}", err=True)

@worker_group.command("stop")
def worker_stop():
    """Gracefully stop all workers."""
    init_db()
    from queuectl.worker import set_worker_stop_flag
    try:
        set_worker_stop_flag(True)
        click.echo("Graceful shutdown requested for all workers.")
    except Exception as e:
        click.echo(f"Error stopping workers: {e}", err=True)

@cli.command("status")
def status():
    """Display system status (configuration and job counts)."""
    init_db()
    
    # Load config values
    config_data = load_config()
    
    conn = get_db_connection()
    try:
        # Get count of jobs in each state
        rows = conn.execute("SELECT state, run_at FROM jobs").fetchall()
        
        counts = {
            'pending': 0,
            'scheduled': 0,
            'processing': 0,
            'completed': 0,
            'failed': 0,
            'dead': 0
        }
        
        now = datetime.datetime.now(datetime.timezone.utc).isoformat()
        for row in rows:
            st = row['state']
            if st == 'pending':
                run_at = row['run_at']
                if run_at and run_at > now:
                    counts['scheduled'] += 1
                else:
                    counts['pending'] += 1
            else:
                counts[st] = counts.get(st, 0) + 1
            
        # Get active worker count based on locked processing jobs
        active_workers = conn.execute(
            "SELECT count(distinct worker_id) as cnt FROM jobs WHERE state = 'processing'"
        ).fetchone()['cnt']
        
        # Check if stop is requested
        stop_requested_row = conn.execute(
            "SELECT value FROM worker_control WHERE key = 'stop_requested'"
        ).fetchone()
        stop_status = "STOP REQUESTED" if stop_requested_row and stop_requested_row['value'] == '1' else "RUNNING/IDLE"
    finally:
        conn.close()
        
    click.echo("=== Configuration ===")
    for key, val in config_data.items():
        click.echo(f"{key}: {val}")
        
    click.echo("\n=== Job Counts ===")
    for state, cnt in counts.items():
        click.echo(f"{state:<10}: {cnt}")
        
    click.echo("\n=== Workers ===")
    click.echo(f"Active workers (processing jobs): {active_workers}")
    click.echo(f"Worker System Status: {stop_status}")

@cli.command("list")
@click.option("--state", type=click.Choice(['pending', 'processing', 'completed', 'failed', 'dead']), help="Filter jobs by state.")
def list_jobs(state):
    """List jobs, optionally filtered by state."""
    init_db()
    conn = get_db_connection()
    try:
        if state:
            rows = conn.execute(
                "SELECT * FROM jobs WHERE state = ? ORDER BY created_at DESC", (state,)
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM jobs ORDER BY created_at DESC"
            ).fetchall()
            
        if not rows:
            click.echo("No jobs found.")
            return
            
        click.echo(f"{'ID':<36} | {'State':<16} | {'Priority':<8} | {'Attempts':<8} | {'Worker ID':<32} | {'Command':<30} | {'Updated At'}")
        click.echo("-" * 146)
        for row in rows:
            state_str = row['state']
            if state_str == 'failed':
                next_retry = row['next_retry_at']
                if next_retry:
                    now = datetime.datetime.now(datetime.timezone.utc).isoformat()
                    if next_retry > now:
                        state_str = 'failed (waiting)'
                    else:
                        state_str = 'failed (ready)'
            elif state_str == 'pending':
                run_at = row['run_at']
                if run_at:
                    now = datetime.datetime.now(datetime.timezone.utc).isoformat()
                    if run_at > now:
                        state_str = 'scheduled (waiting)'
                    else:
                        state_str = 'pending'
            
            w_id = row['worker_id'] or 'None'
            cmd = row['command']
            if len(cmd) > 30:
                cmd = cmd[:27] + "..."
            click.echo(f"{row['id']:<36} | {state_str:<16} | {row['priority']:<8} | {row['attempts']:<8} | {w_id:<32} | {cmd:<30} | {row['updated_at']}")
    finally:
        conn.close()

@click.group("dlq")
def dlq_group():
    """Manage the Dead Letter Queue."""
    pass

@dlq_group.command("list")
def dlq_list():
    """List all dead jobs in the DLQ."""
    init_db()
    from queuectl.dlq import list_dead_jobs
    try:
        jobs = list_dead_jobs()
        if not jobs:
            click.echo("No dead jobs in DLQ.")
            return
        click.echo(f"{'ID':<36} | {'Attempts':<8} | {'Command':<30} | {'Last Error'}")
        click.echo("-" * 100)
        for job in jobs:
            err = job['last_error'] or ''
            if len(err) > 40:
                err = err[:37] + "..."
            cmd = job['command']
            if len(cmd) > 30:
                cmd = cmd[:27] + "..."
            click.echo(f"{job['id']:<36} | {job['attempts']:<8} | {cmd:<30} | {err}")
    except Exception as e:
        click.echo(f"Error listing DLQ jobs: {e}", err=True)

@dlq_group.command("retry")
@click.argument("job_id")
def dlq_retry(job_id):
    """Re-enqueue a dead job from the DLQ."""
    init_db()
    from queuectl.dlq import retry_dead_job
    try:
        success = retry_dead_job(job_id)
        if success:
            click.echo(f"Successfully re-enqueued job '{job_id}' from DLQ.")
        else:
            click.echo(f"Error: Job '{job_id}' not found in dead state.")
    except Exception as e:
        click.echo(f"Error retrying job: {e}", err=True)

@click.group("config")
def config_group():
    """Manage configuration settings."""
    pass

@config_group.command("set")
@click.argument("key")
@click.argument("value")
def config_set(key, value):
    """Update configuration parameter."""
    init_db()
    
    norm_key = key.replace("-", "_")
    if norm_key not in DEFAULT_CONFIG:
        click.echo(f"Warning: '{key}' is not a standard configuration key.")
        
    try:
        set_config_value(key, value)
        click.echo(f"Config updated: {key} = {value}")
    except Exception as e:
        click.echo(f"Error setting configuration: {e}", err=True)

@cli.command("logs")
@click.argument("job_id")
def logs(job_id):
    """View output logs of an executed job."""
    init_db()
    conn = get_db_connection()
    try:
        row = conn.execute(
            "SELECT output, command FROM jobs WHERE id = ?",
            (job_id,)
        ).fetchone()
        if not row:
            click.echo(f"Error: Job '{job_id}' not found.", err=True)
            return
        
        click.echo(f"=== Command execution log for job '{job_id}' ===")
        click.echo(f"Command: {row['command']}")
        click.echo("-" * 50)
        output = row['output']
        if output:
            click.echo(output)
        else:
            click.echo("No logs captured for this job.")
    finally:
        conn.close()

@cli.command("metrics")
def metrics():
    """Display queue and job metrics."""
    init_db()
    conn = get_db_connection()
    try:
        # 1. Total jobs by state
        state_rows = conn.execute("SELECT state, count(*) as cnt FROM jobs GROUP BY state").fetchall()
        state_counts = {s: 0 for s in ['pending', 'processing', 'completed', 'failed', 'dead']}
        total_jobs = 0
        for r in state_rows:
            state_counts[r['state']] = r['cnt']
            total_jobs += r['cnt']
            
        # 2. Avg execution time for completed jobs
        completed_rows = conn.execute("SELECT created_at, updated_at FROM jobs WHERE state = 'completed'").fetchall()
        total_duration = 0.0
        completed_count = len(completed_rows)
        for r in completed_rows:
            try:
                c_dt = datetime.datetime.fromisoformat(r['created_at'])
                u_dt = datetime.datetime.fromisoformat(r['updated_at'])
                total_duration += (u_dt - c_dt).total_seconds()
            except Exception:
                pass
        avg_exec_time = (total_duration / completed_count) if completed_count > 0 else 0.0
        
        # 3. Retry rate: % of completed/dead jobs that needed more than 1 attempt
        finished_rows = conn.execute(
            "SELECT attempts FROM jobs WHERE state IN ('completed', 'dead')"
        ).fetchall()
        finished_count = len(finished_rows)
        retried_count = sum(1 for r in finished_rows if r['attempts'] > 1)
        retry_rate = (retried_count / finished_count * 100.0) if finished_count > 0 else 0.0
        
        # 4. DLQ rate: % of all jobs that ended up dead
        dead_count = state_counts.get('dead', 0)
        dlq_rate = (dead_count / total_jobs * 100.0) if total_jobs > 0 else 0.0
        
        click.echo("=== QueueCTL System Metrics ===")
        click.echo(f"Total Jobs in DB: {total_jobs}")
        click.echo("-" * 35)
        click.echo("Job States Breakdown:")
        for state, cnt in state_counts.items():
            click.echo(f"  {state:<10}: {cnt}")
        click.echo("-" * 35)
        click.echo(f"Average Execution Time (Completed): {avg_exec_time:.2f} seconds")
        click.echo(f"Retry Rate (Completed/Dead with >1 attempts): {retry_rate:.1f}%")
        click.echo(f"DLQ Rate (Dead / Total): {dlq_rate:.1f}%")
    finally:
        conn.close()

cli.add_command(worker_group)
cli.add_command(dlq_group)
cli.add_command(config_group)

def main():
    cli()

if __name__ == "__main__":
    main()
