"""
quality.py — Rule-based data quality checker
Evaluates a list of named rules against a DataFrame and either
warns or raises QualityError based on severity.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from etl.error_handler import QualityError


class DataQualityChecker:
    """
    Run a suite of named quality checks against a Spark DataFrame.

    Rule schema:
    {
        "name":     "no_null_ids",
        "type":     "not_null" | "unique" | "range" | "regex" | "custom_sql",
        "column":   "id",
        "severity": "error" | "warn",
        # Range rule extras:
        "min": 0, "max": 1000000,
        # Regex rule extras:
        "pattern": "^[A-Z]{2}\\d{4}$",
        # Custom SQL extras:
        "sql": "SELECT COUNT(*) FROM current WHERE amount < 0",
        "threshold": 0,      # fail if count EXCEEDS threshold
    }
    """

    def __init__(self, logger):
        self.logger = logger
        self.results: list[dict] = []

    def run(self, df: DataFrame, rules: list[dict]) -> list[dict]:
        """
        Evaluate all rules. Raises QualityError if any 'error'-severity
        rule fails. Returns the full results list.
        """
        self.results = []

        for rule in rules:
            result = self._evaluate(df, rule)
            self.results.append(result)
            status = "PASS" if result["passed"] else "FAIL"
            severity = rule.get("severity", "error").upper()
            self.logger.info(
                f"  QC [{status}] [{severity}] {rule['name']}",
                extra={"qc_result": result},
            )

        failures = [r for r in self.results if not r["passed"] and r["severity"] == "error"]
        if failures:
            names = ", ".join(r["name"] for r in failures)
            raise QualityError(f"Data quality failures (error severity): {names}")

        return self.results

    # ── Rule evaluators ───────────────────────────────────────────────────────

    def _evaluate(self, df: DataFrame, rule: dict) -> dict:
        kind = rule.get("type", "not_null")
        col = rule.get("column")

        try:
            if kind == "not_null":
                passed, detail = self._check_not_null(df, col)
            elif kind == "unique":
                passed, detail = self._check_unique(df, col)
            elif kind == "range":
                passed, detail = self._check_range(df, col, rule.get("min"), rule.get("max"))
            elif kind == "regex":
                passed, detail = self._check_regex(df, col, rule["pattern"])
            elif kind == "row_count":
                passed, detail = self._check_row_count(df, rule.get("min"), rule.get("max"))
            elif kind == "custom_sql":
                passed, detail = self._check_custom_sql(df, rule["sql"], rule.get("threshold", 0))
            else:
                passed, detail = False, f"Unknown rule type: '{kind}'"
        except Exception as exc:
            passed, detail = False, f"Check errored: {exc}"

        return {
            "name":     rule["name"],
            "type":     kind,
            "column":   col,
            "passed":   passed,
            "detail":   detail,
            "severity": rule.get("severity", "error"),
        }

    # ── Individual check implementations ──────────────────────────────────────

    @staticmethod
    def _check_not_null(df: DataFrame, col: str) -> tuple[bool, str]:
        null_count = df.filter(F.col(col).isNull()).count()
        return null_count == 0, f"{null_count} null values in '{col}'"

    @staticmethod
    def _check_unique(df: DataFrame, col: str) -> tuple[bool, str]:
        total = df.count()
        distinct = df.select(col).distinct().count()
        dupes = total - distinct
        return dupes == 0, f"{dupes} duplicate values in '{col}'"

    @staticmethod
    def _check_range(df: DataFrame, col: str, min_val, max_val) -> tuple[bool, str]:
        cond = F.lit(True)
        if min_val is not None:
            cond = cond & (F.col(col) >= min_val)
        if max_val is not None:
            cond = cond & (F.col(col) <= max_val)
        out_of_range = df.filter(~cond).count()
        return out_of_range == 0, f"{out_of_range} values outside [{min_val}, {max_val}]"

    @staticmethod
    def _check_regex(df: DataFrame, col: str, pattern: str) -> tuple[bool, str]:
        invalid = df.filter(~F.col(col).rlike(pattern)).count()
        return invalid == 0, f"{invalid} values don't match pattern '{pattern}'"

    @staticmethod
    def _check_row_count(df: DataFrame, min_rows, max_rows) -> tuple[bool, str]:
        count = df.count()
        ok = True
        if min_rows is not None and count < min_rows:
            ok = False
        if max_rows is not None and count > max_rows:
            ok = False
        return ok, f"Row count = {count:,} (expected [{min_rows}, {max_rows}])"

    @staticmethod
    def _check_custom_sql(df: DataFrame, sql: str, threshold: int) -> tuple[bool, str]:
        df.createOrReplaceTempView("current")
        result = df.sparkSession.sql(sql).collect()
        count = result[0][0] if result else 0
        return count <= threshold, f"Custom SQL returned {count} (threshold={threshold})"
