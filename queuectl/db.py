import sqlite3
import os
from queuectl.config import get_db_path, load_config

def get_db_connection():
    db_path = get_db_path()
    os.makedirs(os.path.dirname(db_path), exist_ok=True)
    conn = sqlite3.connect(db_path)
    # Enable WAL mode and set busy timeout (30 seconds) for concurrency
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA busy_timeout=30000;")
    conn.row_factory = sqlite3.Row
    return conn

def init_db():
    conn = get_db_connection()
    try:
        with conn:
            conn.execute("""
            CREATE TABLE IF NOT EXISTS jobs (
                id TEXT PRIMARY KEY,
                command TEXT NOT NULL,
                state TEXT NOT NULL CHECK(state IN ('pending', 'processing', 'completed', 'failed', 'dead')),
                attempts INTEGER NOT NULL DEFAULT 0,
                max_retries INTEGER NOT NULL,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                worker_id TEXT,
                next_retry_at TEXT,
                last_error TEXT,
                output TEXT,
                timeout_seconds INTEGER,
                run_at TEXT,
                priority INTEGER DEFAULT 0
            );
            """)
            
            # Migration check: add columns to existing databases
            cursor = conn.execute("PRAGMA table_info(jobs);")
            columns = [row['name'] for row in cursor.fetchall()]
            if 'output' not in columns:
                conn.execute("ALTER TABLE jobs ADD COLUMN output TEXT;")
            if 'timeout_seconds' not in columns:
                conn.execute("ALTER TABLE jobs ADD COLUMN timeout_seconds INTEGER;")
            if 'run_at' not in columns:
                conn.execute("ALTER TABLE jobs ADD COLUMN run_at TEXT;")
            if 'priority' not in columns:
                conn.execute("ALTER TABLE jobs ADD COLUMN priority INTEGER DEFAULT 0;")
            conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_jobs_pending 
            ON jobs(state, next_retry_at, created_at);
            """)
            conn.execute("""
            CREATE TABLE IF NOT EXISTS config (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            """)
            conn.execute("""
            CREATE TABLE IF NOT EXISTS worker_control (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            """)
            # Initialize worker_control stop_requested to '0'
            conn.execute("""
            INSERT OR IGNORE INTO worker_control (key, value) VALUES ('stop_requested', '0')
            """)
            
            # Sync config file variables to config table
            config_data = load_config()
            for key, val in config_data.items():
                conn.execute(
                    "INSERT OR IGNORE INTO config (key, value) VALUES (?, ?)",
                    (key, str(val))
                )
    finally:
        conn.close()
