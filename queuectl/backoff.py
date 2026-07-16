from queuectl.config import get_config_value

def calculate_backoff_delay(attempts: int) -> float:
    """
    Calculate exponential backoff delay: backoff_base ** attempts.
    """
    backoff_base = float(get_config_value("backoff_base", 2))
    return backoff_base ** attempts
