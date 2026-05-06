"""
loader.py — Delta Lake writer with MERGE (upsert) support
Handles full-load, append, and SCD-style upsert write modes.
"""

from pyspark.sql import SparkSession, DataFrame
from delta.tables import DeltaTable

from etl.error_handler import PipelineError


class DataLoader:
    """
    Writes a transformed DataFrame to a Delta Lake table.

    Target config schema:
    {
        "table":      "catalog.schema.table",
        "mode":       "append" | "overwrite" | "merge",
        "merge_keys": ["id"],               # required for merge mode
        "partition_by": ["etl_year", "etl_month"],
        "z_order_by": ["customer_id"],      # optional OPTIMIZE hint
        "optimize_after_write": true
    }
    """

    def __init__(self, spark: SparkSession, target: dict, logger):
        self.spark = spark
        self.target = target
        self.logger = logger

    def load(self, df: DataFrame) -> None:
        mode = self.target.get("mode", "append").lower()
        table = self.target["table"]
        self.logger.info(f"Loading to {table} (mode={mode})")

        try:
            if mode == "merge":
                self._merge(df, table)
            elif mode in ("append", "overwrite"):
                self._write(df, table, mode)
            else:
                raise PipelineError(f"Unknown load mode: '{mode}'")

            if self.target.get("optimize_after_write", False):
                self._optimize(table)

        except Exception as exc:
            raise PipelineError(f"Load to '{table}' failed: {exc}") from exc

    # ── Write modes ───────────────────────────────────────────────────────────

    def _write(self, df: DataFrame, table: str, mode: str) -> None:
        writer = (
            df.write
            .format("delta")
            .mode(mode)
            .option("mergeSchema", "true")
        )
        partitions = self.target.get("partition_by", [])
        if partitions:
            writer = writer.partitionBy(*partitions)

        writer.saveAsTable(table)
        self.logger.info(f"  └─ Wrote {df.count():,} rows ({mode})")

    def _merge(self, source_df: DataFrame, table: str) -> None:
        """
        Delta MERGE (upsert): update existing rows, insert new ones.
        Matched on 'merge_keys'; all other columns updated on match.
        """
        keys = self.target.get("merge_keys")
        if not keys:
            raise PipelineError("'merge_keys' required for merge mode")

        # Create table if it doesn't exist yet (first run)
        if not self._table_exists(table):
            self.logger.info(f"  └─ Target {table} not found — creating via initial write")
            self._write(source_df, table, "overwrite")
            return

        delta_table = DeltaTable.forName(self.spark, table)
        join_cond = " AND ".join(f"target.{k} = source.{k}" for k in keys)

        # Build update map: all non-key columns
        update_cols = {c: f"source.{c}" for c in source_df.columns if c not in keys}

        (
            delta_table.alias("target")
            .merge(source_df.alias("source"), join_cond)
            .whenMatchedUpdate(set=update_cols)
            .whenNotMatchedInsertAll()
            .execute()
        )
        self.logger.info(f"  └─ MERGE complete on keys: {keys}")

    # ── Optimize ──────────────────────────────────────────────────────────────

    def _optimize(self, table: str) -> None:
        """Run OPTIMIZE + optional Z-ORDER after write."""
        z_cols = self.target.get("z_order_by", [])
        if z_cols:
            z_clause = f"ZORDER BY ({', '.join(z_cols)})"
            self.spark.sql(f"OPTIMIZE {table} {z_clause}")
            self.logger.info(f"  └─ OPTIMIZE ZORDER BY {z_cols}")
        else:
            self.spark.sql(f"OPTIMIZE {table}")
            self.logger.info(f"  └─ OPTIMIZE complete")

    # ── Helpers ───────────────────────────────────────────────────────────────

    def _table_exists(self, table: str) -> bool:
        try:
            self.spark.sql(f"DESCRIBE TABLE {table}")
            return True
        except Exception:
            return False
