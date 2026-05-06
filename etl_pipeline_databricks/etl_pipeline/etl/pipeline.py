"""
pipeline.py — Main ETL orchestrator for Databricks Workflow
Handles full Extract → Transform → Load cycle with structured
logging, retry logic, and run-metadata tracking.
"""

import sys
import uuid
from datetime import datetime
from pyspark.sql import SparkSession

from etl.extractor import DataExtractor
from etl.transformer import DataTransformer
from etl.loader import DataLoader
from etl.logger import PipelineLogger
from etl.quality import DataQualityChecker
from etl.error_handler import with_retry, PipelineError


def build_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("ETL_Pipeline")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .getOrCreate()
    )


def run_pipeline(config: dict) -> dict:
    """
    Entry point for the Databricks Job Task.

    Parameters
    ----------
    config : dict  — resolved pipeline configuration (see config/pipeline_config.py)

    Returns
    -------
    dict  — run metadata written to the audit Delta table
    """
    run_id = str(uuid.uuid4())
    started_at = datetime.utcnow()

    spark = build_spark()
    logger = PipelineLogger(run_id=run_id, pipeline_name=config["name"])
    logger.info("Pipeline started", extra={"config": config["name"]})

    metadata = {
        "run_id": run_id,
        "pipeline": config["name"],
        "started_at": started_at.isoformat(),
        "status": "RUNNING",
        "rows_extracted": 0,
        "rows_loaded": 0,
        "errors": [],
    }

    try:
        # ── EXTRACT ──────────────────────────────────────────────────────────
        logger.info("Phase: EXTRACT")
        extractor = DataExtractor(spark, config["sources"], logger)
        raw_df = with_retry(extractor.extract, retries=3, backoff=5)
        metadata["rows_extracted"] = raw_df.count()
        logger.info(f"Extracted {metadata['rows_extracted']:,} rows")

        # ── DATA QUALITY (Bronze) ─────────────────────────────────────────
        logger.info("Phase: QUALITY CHECK (Bronze)")
        checker = DataQualityChecker(logger)
        checker.run(raw_df, rules=config["quality_rules"]["bronze"])

        # ── TRANSFORM ────────────────────────────────────────────────────────
        logger.info("Phase: TRANSFORM")
        transformer = DataTransformer(spark, config["transformations"], logger)
        silver_df = transformer.transform(raw_df)

        # ── DATA QUALITY (Silver) ─────────────────────────────────────────
        logger.info("Phase: QUALITY CHECK (Silver)")
        checker.run(silver_df, rules=config["quality_rules"]["silver"])

        # ── LOAD ─────────────────────────────────────────────────────────────
        logger.info("Phase: LOAD")
        loader = DataLoader(spark, config["target"], logger)
        with_retry(loader.load, retries=3, backoff=10)(silver_df)
        metadata["rows_loaded"] = silver_df.count()
        logger.info(f"Loaded {metadata['rows_loaded']:,} rows → {config['target']['table']}")

        metadata["status"] = "SUCCESS"

    except PipelineError as exc:
        metadata["status"] = "FAILED"
        metadata["errors"].append(str(exc))
        logger.error(f"Pipeline failed: {exc}", exc_info=True)
        raise  # Databricks marks the task as failed

    finally:
        metadata["finished_at"] = datetime.utcnow().isoformat()
        _write_audit(spark, metadata, config["audit_table"])
        logger.info("Run metadata written", extra={"run_id": run_id})

    return metadata


def _write_audit(spark: SparkSession, metadata: dict, table: str) -> None:
    """Append run metadata to the Delta audit table."""
    from pyspark.sql.types import StructType, StructField, StringType, LongType

    schema = StructType([
        StructField("run_id",        StringType(), False),
        StructField("pipeline",      StringType(), False),
        StructField("started_at",    StringType(), False),
        StructField("finished_at",   StringType(), True),
        StructField("status",        StringType(), False),
        StructField("rows_extracted",LongType(),   True),
        StructField("rows_loaded",   LongType(),   True),
        StructField("errors",        StringType(), True),
    ])

    row = [(
        metadata["run_id"],
        metadata["pipeline"],
        metadata["started_at"],
        metadata.get("finished_at"),
        metadata["status"],
        metadata.get("rows_extracted", 0),
        metadata.get("rows_loaded", 0),
        str(metadata.get("errors", [])),
    )]

    audit_df = spark.createDataFrame(row, schema)
    (
        audit_df.write
        .format("delta")
        .mode("append")
        .saveAsTable(table)
    )


# ── Databricks notebook / task entry ─────────────────────────────────────────
if __name__ == "__main__":
    from config.pipeline_config import PIPELINE_CONFIG
    result = run_pipeline(PIPELINE_CONFIG)
    print(result)
    sys.exit(0 if result["status"] == "SUCCESS" else 1)
