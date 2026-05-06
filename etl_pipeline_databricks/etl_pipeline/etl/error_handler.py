"""
error_handler.py — Retry logic, circuit-breaking, and custom exceptions
Provides a @with_retry decorator and PipelineError hierarchy used
throughout the ETL stages.
"""

import functools
import time
import traceback
from typing import Callable, Type, Union


# ── Exception hierarchy ───────────────────────────────────────────────────────

class PipelineError(Exception):
    """Base exception for all ETL pipeline errors."""


class ExtractError(PipelineError):
    """Raised when data extraction fails."""


class TransformError(PipelineError):
    """Raised when a transformation step fails."""


class LoadError(PipelineError):
    """Raised when writing to the target fails."""


class QualityError(PipelineError):
    """Raised when data quality checks fail and pipeline should halt."""


# ── Retry decorator ───────────────────────────────────────────────────────────

def with_retry(
    fn: Callable = None,
    *,
    retries: int = 3,
    backoff: float = 2.0,
    multiplier: float = 2.0,
    exceptions: tuple[Type[Exception], ...] = (Exception,),
) -> Callable:
    """
    Retry decorator / wrapper with exponential back-off.

    Usage as decorator:
        @with_retry(retries=3, backoff=5)
        def my_func(): ...

    Usage as wrapper (for methods):
        result = with_retry(obj.method, retries=3, backoff=5)()

    Parameters
    ----------
    retries    : number of additional attempts after the first failure
    backoff    : initial wait in seconds between attempts
    multiplier : factor to multiply backoff by after each attempt
    exceptions : tuple of exception types to retry on
    """
    def decorator(func: Callable) -> Callable:
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            last_exc: Exception | None = None
            delay = backoff
            for attempt in range(retries + 1):
                try:
                    return func(*args, **kwargs)
                except QualityError:
                    raise  # Never retry quality failures — data is bad
                except exceptions as exc:
                    last_exc = exc
                    if attempt < retries:
                        print(
                            f"[RETRY] {func.__name__} attempt {attempt + 1}/{retries + 1} "
                            f"failed: {exc}. Retrying in {delay:.1f}s…"
                        )
                        time.sleep(delay)
                        delay *= multiplier
                    else:
                        print(f"[FAILED] {func.__name__} exhausted {retries + 1} attempts.")
            raise PipelineError(
                f"{func.__name__} failed after {retries + 1} attempts"
            ) from last_exc
        return wrapper

    # Allow both @with_retry and with_retry(fn, retries=N)
    if fn is not None:
        return decorator(fn)
    return decorator


# ── Dead-letter queue helper ──────────────────────────────────────────────────

def send_to_dlq(spark, df, dlq_table: str, reason: str) -> None:
    """
    Write failed records to a dead-letter Delta table for later inspection.
    Attach failure reason and current timestamp.
    """
    from pyspark.sql import functions as F

    dlq_df = (
        df
        .withColumn("_dlq_reason", F.lit(reason))
        .withColumn("_dlq_timestamp", F.current_timestamp())
    )
    dlq_df.write.format("delta").mode("append").saveAsTable(dlq_table)
    print(f"[DLQ] Sent {dlq_df.count()} records to {dlq_table}")


# ── Alert helper (Slack / email via Databricks notification) ──────────────────

def send_alert(message: str, webhook_url: str = None) -> None:
    """
    Send a failure alert to a Slack webhook.
    In production, wire this to Databricks notification destinations instead.
    """
    if not webhook_url:
        print(f"[ALERT] {message}")
        return
    try:
        import requests
        requests.post(webhook_url, json={"text": f":rotating_light: *ETL Alert*\n{message}"}, timeout=5)
    except Exception as exc:
        print(f"[ALERT] Failed to send Slack alert: {exc}\nOriginal message: {message}")
