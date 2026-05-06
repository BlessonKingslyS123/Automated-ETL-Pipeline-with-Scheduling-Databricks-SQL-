"""
extractor.py — Multi-source data extractor
Supports REST APIs, JDBC databases, and cloud file systems (S3 / ADLS / GCS).
"""

import json
import requests
from typing import Optional
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

from etl.error_handler import PipelineError


class DataExtractor:
    """
    Reads raw data from one or more source definitions and returns
    a unified Spark DataFrame tagged with ingestion metadata.

    Source config schema:
    {
        "type": "jdbc" | "api" | "file",
        "alias": "my_source",
        # JDBC
        "jdbc_url": "...", "table": "...", "user": "...", "password_secret": "...",
        # API
        "endpoint": "...", "headers": {...}, "params": {...},
        # FILE
        "path": "s3a://bucket/prefix/", "format": "parquet" | "json" | "csv"
    }
    """

    def __init__(self, spark: SparkSession, sources: list[dict], logger):
        self.spark = spark
        self.sources = sources
        self.logger = logger

    def extract(self) -> DataFrame:
        """Extract from all configured sources and union results."""
        frames: list[DataFrame] = []

        for source in self.sources:
            alias = source.get("alias", source["type"])
            self.logger.info(f"Extracting from source: {alias}")
            try:
                df = self._dispatch(source)
                df = df.withColumn("_source", F.lit(alias))
                df = df.withColumn("_ingested_at", F.current_timestamp())
                frames.append(df)
                self.logger.info(f"  └─ {alias}: {df.count():,} rows")
            except Exception as exc:
                raise PipelineError(f"Extract failed for source '{alias}': {exc}") from exc

        if not frames:
            raise PipelineError("No source frames extracted — check source config.")

        result = frames[0]
        for frame in frames[1:]:
            result = result.unionByName(frame, allowMissingColumns=True)

        return result

    # ── Dispatch ──────────────────────────────────────────────────────────────

    def _dispatch(self, source: dict) -> DataFrame:
        kind = source["type"].lower()
        if kind == "jdbc":
            return self._from_jdbc(source)
        elif kind == "api":
            return self._from_api(source)
        elif kind == "file":
            return self._from_file(source)
        else:
            raise PipelineError(f"Unknown source type: '{kind}'")

    # ── JDBC ─────────────────────────────────────────────────────────────────

    def _from_jdbc(self, cfg: dict) -> DataFrame:
        # Retrieve secret from Databricks secret scope (never hard-code creds)
        password = self._get_secret(cfg["password_secret"])
        return (
            self.spark.read
            .format("jdbc")
            .option("url", cfg["jdbc_url"])
            .option("dbtable", cfg.get("query", cfg["table"]))
            .option("user", cfg["user"])
            .option("password", password)
            .option("numPartitions", cfg.get("num_partitions", 8))
            .option("partitionColumn", cfg.get("partition_col", "id"))
            .option("lowerBound", cfg.get("lower_bound", 0))
            .option("upperBound", cfg.get("upper_bound", 1_000_000))
            .load()
        )

    # ── REST API ──────────────────────────────────────────────────────────────

    def _from_api(self, cfg: dict) -> DataFrame:
        token = self._get_secret(cfg.get("token_secret", ""))
        headers = {**cfg.get("headers", {})}
        if token:
            headers["Authorization"] = f"Bearer {token}"

        records: list[dict] = []
        url: Optional[str] = cfg["endpoint"]

        while url:
            resp = requests.get(url, headers=headers, params=cfg.get("params", {}), timeout=30)
            resp.raise_for_status()
            body = resp.json()
            page_data = body if isinstance(body, list) else body.get("data", body.get("results", [body]))
            records.extend(page_data)
            # Follow cursor / next-page links
            url = body.get("next") if isinstance(body, dict) else None

        if not records:
            self.logger.warning(f"API endpoint {cfg['endpoint']} returned 0 records")

        return self.spark.createDataFrame(records)

    # ── File ──────────────────────────────────────────────────────────────────

    def _from_file(self, cfg: dict) -> DataFrame:
        fmt = cfg.get("format", "parquet").lower()
        reader = self.spark.read.format(fmt)

        if fmt == "csv":
            reader = reader.option("header", "true").option("inferSchema", "true")
        if fmt == "json":
            reader = reader.option("multiLine", cfg.get("multiline", "false"))

        return reader.load(cfg["path"])

    # ── Helpers ───────────────────────────────────────────────────────────────

    @staticmethod
    def _get_secret(secret_key: str) -> str:
        """Fetch from Databricks secret scope. Falls back gracefully in tests."""
        if not secret_key:
            return ""
        try:
            from pyspark.dbutils import DBUtils  # available only on Databricks
            scope, key = secret_key.split("/", 1)
            return DBUtils(None).secrets.get(scope=scope, key=key)
        except Exception:
            import os
            return os.environ.get(secret_key, "")
