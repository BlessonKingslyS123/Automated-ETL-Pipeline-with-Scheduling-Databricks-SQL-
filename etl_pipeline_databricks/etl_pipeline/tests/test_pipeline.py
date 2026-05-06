"""
tests/test_pipeline.py — Unit tests (PySpark-free fast path)
Uses mocks to verify transform logic, quality rules, and error
handling without needing a live Spark cluster.
"""

import pytest
from unittest.mock import MagicMock, patch, call
from etl.error_handler import with_retry, PipelineError, QualityError
from etl.logger import PipelineLogger


# ── Fixtures ──────────────────────────────────────────────────────────────────

@pytest.fixture
def logger():
    return PipelineLogger(run_id="test-run-001", pipeline_name="test")


# ═════════════════════════════════════════════════════════════════════════════
# Logger tests
# ═════════════════════════════════════════════════════════════════════════════

class TestPipelineLogger:

    def test_emits_json_with_run_id(self, logger, capsys):
        logger.info("hello world")
        out = capsys.readouterr().out
        import json
        record = json.loads(out.strip())
        assert record["message"] == "hello world"
        assert record["run_id"] == "test-run-001"
        assert record["level"] == "INFO"

    def test_extra_fields_included(self, logger, capsys):
        logger.info("test", extra={"rows": 42})
        out = capsys.readouterr().out
        import json
        record = json.loads(out.strip())
        assert record["rows"] == 42

    def test_warning_level(self, logger, capsys):
        logger.warning("something odd")
        out = capsys.readouterr().out
        import json
        record = json.loads(out.strip())
        assert record["level"] == "WARNING"


# ═════════════════════════════════════════════════════════════════════════════
# Retry decorator tests
# ═════════════════════════════════════════════════════════════════════════════

class TestWithRetry:

    def test_succeeds_on_first_try(self):
        fn = MagicMock(return_value="ok")
        wrapped = with_retry(fn, retries=3, backoff=0)
        assert wrapped() == "ok"
        assert fn.call_count == 1

    def test_retries_on_failure(self):
        fn = MagicMock(side_effect=[ValueError("fail"), ValueError("fail"), "ok"])
        wrapped = with_retry(fn, retries=3, backoff=0)
        assert wrapped() == "ok"
        assert fn.call_count == 3

    def test_raises_after_exhausting_retries(self):
        fn = MagicMock(side_effect=ValueError("always fails"))
        wrapped = with_retry(fn, retries=2, backoff=0)
        with pytest.raises(PipelineError, match="failed after 3 attempts"):
            wrapped()
        assert fn.call_count == 3

    def test_never_retries_quality_error(self):
        fn = MagicMock(side_effect=QualityError("bad data"))
        wrapped = with_retry(fn, retries=5, backoff=0)
        with pytest.raises(QualityError):
            wrapped()
        assert fn.call_count == 1  # no retries

    def test_used_as_decorator(self):
        call_count = {"n": 0}

        @with_retry(retries=2, backoff=0)
        def flaky():
            call_count["n"] += 1
            if call_count["n"] < 3:
                raise RuntimeError("not yet")
            return "done"

        assert flaky() == "done"
        assert call_count["n"] == 3


# ═════════════════════════════════════════════════════════════════════════════
# Data quality tests (mocked Spark)
# ═════════════════════════════════════════════════════════════════════════════

class TestDataQualityChecker:

    def _make_checker(self, logger):
        from etl.quality import DataQualityChecker
        return DataQualityChecker(logger)

    def _make_df(self, rows, schema_cols):
        """Build a mock DataFrame whose .filter().count() we can control."""
        df = MagicMock()
        df.columns = schema_cols
        df.count.return_value = len(rows)

        # Filter always returns empty (all rows pass) by default
        empty = MagicMock()
        empty.count.return_value = 0
        df.filter.return_value = empty

        # Distinct returns all (no dupes) by default
        distinct = MagicMock()
        distinct.count.return_value = len(rows)
        df.select.return_value.distinct.return_value = distinct

        return df

    def test_not_null_passes(self, logger):
        checker = self._make_checker(logger)
        df = self._make_df(["row1", "row2"], ["id", "email"])
        rule = {"name": "id_not_null", "type": "not_null", "column": "id", "severity": "error"}
        results = checker.run(df, [rule])
        assert results[0]["passed"] is True

    def test_not_null_fails_raises(self, logger):
        from etl.quality import DataQualityChecker
        checker = DataQualityChecker(logger)
        df = MagicMock()
        df.columns = ["id"]
        bad = MagicMock()
        bad.count.return_value = 5  # 5 nulls
        df.filter.return_value = bad

        rule = {"name": "id_not_null", "type": "not_null", "column": "id", "severity": "error"}
        with pytest.raises(QualityError):
            checker.run(df, [rule])

    def test_warn_severity_does_not_raise(self, logger):
        from etl.quality import DataQualityChecker
        checker = DataQualityChecker(logger)
        df = MagicMock()
        bad = MagicMock()
        bad.count.return_value = 3  # 3 nulls, but only a warning
        df.filter.return_value = bad

        rule = {"name": "email_warn", "type": "not_null", "column": "email", "severity": "warn"}
        results = checker.run(df, [rule])  # should NOT raise
        assert results[0]["passed"] is False
        assert results[0]["severity"] == "warn"

    def test_row_count_passes(self, logger):
        from etl.quality import DataQualityChecker
        checker = DataQualityChecker(logger)
        df = MagicMock()
        df.count.return_value = 1000

        rule = {"name": "has_rows", "type": "row_count", "min": 1, "severity": "error"}
        results = checker.run(df, [rule])
        assert results[0]["passed"] is True

    def test_row_count_fails_on_empty(self, logger):
        from etl.quality import DataQualityChecker
        checker = DataQualityChecker(logger)
        df = MagicMock()
        df.count.return_value = 0

        rule = {"name": "has_rows", "type": "row_count", "min": 1, "severity": "error"}
        with pytest.raises(QualityError):
            checker.run(df, [rule])


# ═════════════════════════════════════════════════════════════════════════════
# Transformer placeholder tests
# ═════════════════════════════════════════════════════════════════════════════

class TestTransformer:

    def test_resolve_placeholders(self):
        from etl.transformer import DataTransformer
        sql = "SELECT * FROM t WHERE dt = '{{run_date}}'"
        resolved = DataTransformer._resolve_placeholders(sql, {"run_date": "2024-01-15"})
        assert "2024-01-15" in resolved
        assert "{{run_date}}" not in resolved

    def test_resolve_multiple_placeholders(self):
        from etl.transformer import DataTransformer
        sql = "{{schema}}.{{table}}"
        resolved = DataTransformer._resolve_placeholders(sql, {"schema": "gold", "table": "customers"})
        assert resolved == "gold.customers"
