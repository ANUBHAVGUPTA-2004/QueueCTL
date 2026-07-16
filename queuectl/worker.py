import time
import os
import sys
import signal
import subprocess
import logging
import uuid
import multiprocessing
from queuectl.db import get_db_connection
from queuectl.job import Job
from queuectl.config import get_config_value

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='[%(asctime)s] [Worker %(process)d] %(levelname)s: %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger("queuectl.worker")

# Local flag to control the loop
shutdown_flag = False

def signal_handler(signum, frame):
    global shutdown_flag
    logger.info("Signal received. Initiating graceful shutdown...")
    shutdown_flag = True

def kill_process_tree(pid: int):
    """
    Forcibly terminate a process tree (process and all its children).
    """
    if os.name == 'nt':
        try:
            subprocess.run(["taskkill", "/F", "/T", "/PID", str(pid)], capture_output=True)
        except Exception:
            pass
    else:
        try:
            os.killpg(os.getpgid(pid), signal.SIGKILL)
        except Exception:
            try:
                os.kill(pid, signal.SIGKILL)
            except Exception:
                pass

def is_stop_requested():
    conn = get_db_connection()
    try:
        row = conn.execute(
            "SELECT value FROM worker_control WHERE key = 'stop_requested'"
        ).fetchone()
        if row and row['value'] == '1':
            return True
    except Exception as e:
        logger.error(f"Error checking stop flag in DB: {e}")
    finally:
        conn.close()
    return False

def worker_run(worker_id: str):
    global shutdown_flag
    # Augment worker_id with the child process PID for robustness checking
    import os
    worker_id = f"{worker_id}_pid_{os.getpid()}"
    
    # Register signal handlers for graceful exit on signals
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    logger.info(f"Worker {worker_id} started.")
    
    # Wait loop
    while not shutdown_flag:
        if is_stop_requested():
            logger.info("Stop requested via database flag. Exiting...")
            break
            
        poll_interval = float(get_config_value("poll_interval_seconds", 1))
        
        job = None
        try:
            job = Job.claim(worker_id)
        except Exception as e:
            logger.error(f"Error claiming job: {e}")
            time.sleep(poll_interval)
            continue
            
        if job:
            job_id = job['id']
            command = job['command']
            logger.info(f"Claimed job {job_id}: '{command}'")
            
            # Get timeout value from job or fall back to configuration
            timeout_val = job.get('timeout_seconds')
            if timeout_val is None:
                timeout_val = int(get_config_value("timeout_seconds", 300))
                
            try:
                popen_args = {}
                if os.name != 'nt':
                    popen_args['preexec_fn'] = os.setsid
                    
                proc = subprocess.Popen(
                    command,
                    shell=True,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                    **popen_args
                )
                
                try:
                    stdout, stderr = proc.communicate(timeout=timeout_val)
                    returncode = proc.returncode
                    combined_output = f"Stdout:\n{stdout}\nStderr:\n{stderr}"
                    
                    if returncode == 0:
                        logger.info(f"Job {job_id} completed successfully.")
                        Job.complete(job_id, output=combined_output)
                    else:
                        error_msg = f"Command failed with exit code {returncode}.\nStderr: {stderr.strip()}"
                        logger.error(f"Job {job_id} failed: {error_msg}")
                        Job.fail(job_id, error_msg, output=combined_output)
                except subprocess.TimeoutExpired:
                    logger.warning(f"Job {job_id} exceeded timeout of {timeout_val}s. Killing process tree...")
                    kill_process_tree(proc.pid)
                    stdout, stderr = proc.communicate()
                    combined_output = f"Stdout:\n{stdout}\nStderr:\n{stderr}"
                    error_msg = f"Job timed out after {timeout_val}s"
                    logger.error(f"Job {job_id} failed: {error_msg}")
                    Job.fail(job_id, error_msg, output=combined_output)
            except Exception as e:
                error_msg = f"Failed to execute command: {str(e)}"
                logger.error(f"Job {job_id} execution error: {error_msg}")
                Job.fail(job_id, error_msg, output=error_msg)
        else:
            time.sleep(poll_interval)
            
    logger.info(f"Worker {worker_id} shutdown complete.")

def set_worker_stop_flag(value: bool):
    conn = get_db_connection()
    try:
        with conn:
            conn.execute(
                "UPDATE worker_control SET value = ? WHERE key = 'stop_requested'",
                ('1' if value else '0',)
            )
    finally:
        conn.close()

def start_workers(count: int):
    # Make sure we don't start with stop flag set
    set_worker_stop_flag(False)
    
    processes = []
    logger.info(f"Spawning {count} worker processes...")
    
    ctx = multiprocessing.get_context("spawn")
    
    for i in range(count):
        worker_id = f"worker_{i}_{uuid.uuid4().hex[:8]}"
        p = ctx.Process(target=worker_run, args=(worker_id,))
        processes.append(p)
        p.start()
        
    logger.info(f"All {count} workers spawned. Waiting for execution. Press Ctrl+C to stop.")
    
    def parent_signal_handler(signum, frame):
        logger.info("Parent received signal. Propagating stop request to all workers...")
        set_worker_stop_flag(True)
        
    signal.signal(signal.SIGINT, parent_signal_handler)
    signal.signal(signal.SIGTERM, parent_signal_handler)
    
    try:
        while any(p.is_alive() for p in processes):
            for p in processes:
                p.join(timeout=0.5)
    except KeyboardInterrupt:
        logger.info("KeyboardInterrupt in parent. Stopping workers...")
        set_worker_stop_flag(True)
        for p in processes:
            p.join()
            
    logger.info("All worker processes stopped.")
