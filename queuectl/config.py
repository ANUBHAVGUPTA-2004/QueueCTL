import os
import json

DEFAULT_CONFIG = {
    "max_retries": 3,
    "backoff_base": 2,
    "poll_interval_seconds": 1,
    "timeout_seconds": 300
}

def get_config_dir():
    # Allow overriding via env var for testing
    env_dir = os.environ.get("QUEUECTL_DIR")
    if env_dir:
        return os.path.abspath(env_dir)
    return os.path.abspath(os.path.expanduser("~/.queuectl"))

def get_config_path():
    return os.path.join(get_config_dir(), "config.json")

def get_db_path():
    # Allow overriding via env var for testing
    env_db = os.environ.get("QUEUECTL_DB_PATH")
    if env_db:
        return os.path.abspath(env_db)
    return os.path.join(get_config_dir(), "queuectl.db")

def load_config():
    config_dir = get_config_dir()
    os.makedirs(config_dir, exist_ok=True)
    config_path = get_config_path()
    if not os.path.exists(config_path):
        with open(config_path, "w") as f:
            json.dump(DEFAULT_CONFIG, f, indent=2)
        return DEFAULT_CONFIG.copy()
    try:
        with open(config_path, "r") as f:
            config = json.load(f)
            # Ensure all defaults are present
            updated = False
            for k, v in DEFAULT_CONFIG.items():
                if k not in config:
                    config[k] = v
                    updated = True
            if updated:
                save_config(config)
            return config
    except Exception:
        return DEFAULT_CONFIG.copy()

def save_config(config):
    config_dir = get_config_dir()
    os.makedirs(config_dir, exist_ok=True)
    config_path = get_config_path()
    with open(config_path, "w") as f:
        json.dump(config, f, indent=2)

def get_config_value(key, default=None):
    norm_key = key.replace("-", "_")
    config = load_config()
    val = config.get(norm_key, default)
    if val is None and norm_key in DEFAULT_CONFIG:
        val = DEFAULT_CONFIG[norm_key]
    return val

def set_config_value(key, value):
    # Normalize key (e.g. max-retries or max_retries)
    norm_key = key.replace("-", "_")
    
    # Try to cast value appropriately
    if norm_key in DEFAULT_CONFIG:
        try:
            value = type(DEFAULT_CONFIG[norm_key])(value)
        except ValueError:
            pass
            
    config = load_config()
    config[norm_key] = value
    save_config(config)
    
    # Sync with DB config table
    try:
        from queuectl.db import get_db_connection
        conn = get_db_connection()
        try:
            with conn:
                conn.execute(
                    "INSERT OR REPLACE INTO config (key, value) VALUES (?, ?)",
                    (norm_key, str(value))
                )
        finally:
            conn.close()
    except Exception:
        # DB may not be initialized yet or not accessible, which is fine during setup
        pass
