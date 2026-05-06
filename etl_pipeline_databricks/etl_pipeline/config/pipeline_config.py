"""
pipeline_config.py — Central configuration for the ETL pipeline
Edit this file to point at your sources, targets, and quality rules.
All secrets use Databricks secret scope references: "scope/key"
"""

PIPELINE_CONFIG = {
    # ── Identity ──────────────────────────────────────────────────────────────
    "name": "customer_etl",
    "version": "1.0.0",

    # ── Audit ─────────────────────────────────────────────────────────────────
    "audit_table": "main.etl_ops.pipeline_audit",

    # ── Sources ───────────────────────────────────────────────────────────────
    "sources": [
        {
            "alias": "crm_db",
            "type": "jdbc",
            "jdbc_url": "jdbc:postgresql://crm-prod.internal:5432/customers",
            "table": "(SELECT * FROM customers WHERE updated_at > CURRENT_DATE - INTERVAL '1 day') t",
            "user": "etl_reader",
            "password_secret": "etl-secrets/crm-db-password",
            "num_partitions": 8,
            "partition_col": "id",
            "lower_bound": 1,
            "upper_bound": 10_000_000,
        },
        {
            "alias": "orders_api",
            "type": "api",
            "endpoint": "https://api.internal/v2/orders",
            "token_secret": "etl-secrets/orders-api-token",
            "params": {"since": "yesterday", "limit": 500},
        },
    ],

    # ── Transformations (applied in order) ────────────────────────────────────
    "transformations": [
        {
            "name": "cleanse",
            "type": "sql",
            "file": "01_cleanse.sql",
            "input_view": "current",
            "params": {"run_date": "{{ today }}"},   # resolved at runtime
        },
        {
            "name": "add_derived_columns",
            "type": "python",
            "fn": "add_derived_columns",
            "params": {"timestamp_cols": ["created_at", "updated_at"]},
        },
        {
            "name": "deduplicate",
            "type": "python",
            "fn": "deduplicate",
            "params": {"keys": ["id"], "order_col": "_ingested_at"},
        },
        {
            "name": "enrich",
            "type": "sql",
            "file": "02_enrich.sql",
            "input_view": "current",
        },
    ],

    # ── Data quality rules ────────────────────────────────────────────────────
    "quality_rules": {
        "bronze": [
            {"name": "bronze_has_rows",   "type": "row_count", "min": 1,       "severity": "error"},
            {"name": "id_not_null",       "type": "not_null",  "column": "id", "severity": "error"},
        ],
        "silver": [
            {"name": "id_unique",         "type": "unique",    "column": "id",     "severity": "error"},
            {"name": "email_not_null",    "type": "not_null",  "column": "email",  "severity": "error"},
            {"name": "email_format",      "type": "regex",     "column": "email",
             "pattern": r"^[^@\s]+@[^@\s]+\.[^@\s]+$",                              "severity": "warn"},
            {"name": "amount_positive",   "type": "range",     "column": "amount",
             "min": 0,                                                                "severity": "warn"},
            {"name": "load_ratio_ok",     "type": "custom_sql",
             "sql": "SELECT COUNT(*) FROM current WHERE id IS NULL OR email IS NULL",
             "threshold": 0,                                                          "severity": "error"},
        ],
    },

    # ── Target ────────────────────────────────────────────────────────────────
    "target": {
        "table": "main.gold.customers",
        "mode": "merge",
        "merge_keys": ["id"],
        "partition_by": ["etl_year", "etl_month"],
        "z_order_by": ["id", "email_domain"],
        "optimize_after_write": True,
    },
}
