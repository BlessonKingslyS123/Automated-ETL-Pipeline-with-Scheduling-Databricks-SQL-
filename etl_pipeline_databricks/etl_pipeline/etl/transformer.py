"""
transformer.py — PySpark + SQL transformation engine
Reads SQL files, resolves Jinja-style placeholders, and applies
them as Spark SQL views or DataFrame operations.
"""

import re
from pathlib import Path
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType

from etl.error_handler import PipelineError


SQL_DIR = Path(__file__).parent.parent / "sql"


class DataTransformer:
    """
    Applies an ordered list of transformation steps to a raw DataFrame.

    Transformation config schema:
    [
      {"name": "cleanse",    "type": "sql",    "file": "cleanse.sql"},
      {"name": "enrich",     "type": "python", "fn":  "add_derived_columns"},
      {"name": "deduplicate","type": "python", "fn":  "deduplicate"},
    ]
    """

    def __init__(self, spark: SparkSession, transformations: list[dict], logger):
        self.spark = spark
        self.transformations = transformations
        self.logger = logger

    def transform(self, df: DataFrame) -> DataFrame:
        """Apply all configured transformations in sequence."""
        # Register raw DataFrame as a temp view so SQL steps can reference it
        df.createOrReplaceTempView("raw_source")
        current_df = df

        for step in self.transformations:
            name = step["name"]
            kind = step.get("type", "sql")
            self.logger.info(f"Transform step: {name} ({kind})")

            try:
                if kind == "sql":
                    current_df = self._apply_sql(current_df, step)
                elif kind == "python":
                    current_df = self._apply_python(current_df, step)
                else:
                    raise PipelineError(f"Unknown transform type: '{kind}'")

                current_df.createOrReplaceTempView("current")
                self.logger.info(f"  └─ {name}: {current_df.count():,} rows")

            except Exception as exc:
                raise PipelineError(f"Transform step '{name}' failed: {exc}") from exc

        return current_df

    # ── SQL step ──────────────────────────────────────────────────────────────

    def _apply_sql(self, df: DataFrame, step: dict) -> DataFrame:
        sql_file = SQL_DIR / step["file"]
        if not sql_file.exists():
            raise PipelineError(f"SQL file not found: {sql_file}")

        sql = sql_file.read_text()
        sql = self._resolve_placeholders(sql, step.get("params", {}))
        self.logger.debug(f"Executing SQL:\n{sql}")

        df.createOrReplaceTempView(step.get("input_view", "current"))
        return self.spark.sql(sql)

    # ── Python step ───────────────────────────────────────────────────────────

    def _apply_python(self, df: DataFrame, step: dict) -> DataFrame:
        fn_name = step["fn"]
        method = getattr(self, f"_fn_{fn_name}", None)
        if method is None:
            raise PipelineError(f"No Python transform function: '_fn_{fn_name}'")
        return method(df, step.get("params", {}))

    # ── Built-in Python transforms ────────────────────────────────────────────

    def _fn_add_derived_columns(self, df: DataFrame, params: dict) -> DataFrame:
        """Add common audit / derived columns."""
        df = df.withColumn("etl_run_date", F.current_date())
        df = df.withColumn("etl_year",     F.year("etl_run_date"))
        df = df.withColumn("etl_month",    F.month("etl_run_date"))

        # Cast timestamp columns listed in params
        for col_name in params.get("timestamp_cols", []):
            if col_name in df.columns:
                df = df.withColumn(col_name, F.col(col_name).cast(TimestampType()))

        return df

    def _fn_deduplicate(self, df: DataFrame, params: dict) -> DataFrame:
        """Remove duplicates, keeping the most-recent record per key."""
        keys = params.get("keys", [])
        order_col = params.get("order_col", "_ingested_at")

        if not keys:
            return df.dropDuplicates()

        from pyspark.sql.window import Window
        window = Window.partitionBy(*keys).orderBy(F.col(order_col).desc())
        return (
            df.withColumn("_row_num", F.row_number().over(window))
              .filter(F.col("_row_num") == 1)
              .drop("_row_num")
        )

    def _fn_flatten_json(self, df: DataFrame, params: dict) -> DataFrame:
        """Flatten nested struct/map columns up one level."""
        for col_name in params.get("columns", []):
            if col_name not in df.columns:
                continue
            nested = df.schema[col_name].dataType
            if hasattr(nested, "fields"):
                for field in nested.fields:
                    df = df.withColumn(
                        f"{col_name}_{field.name}",
                        F.col(f"{col_name}.{field.name}"),
                    )
                df = df.drop(col_name)
        return df

    # ── Utilities ─────────────────────────────────────────────────────────────

    @staticmethod
    def _resolve_placeholders(sql: str, params: dict) -> str:
        """Replace {{key}} placeholders in SQL with config values."""
        for key, value in params.items():
            sql = re.sub(r"\{\{" + re.escape(key) + r"\}\}", str(value), sql)
        return sql
