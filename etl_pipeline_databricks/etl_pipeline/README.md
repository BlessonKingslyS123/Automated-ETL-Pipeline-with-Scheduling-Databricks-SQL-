# Automated ETL Pipeline — Databricks + Delta Lake

Production-grade ETL system with scheduled runs, structured logging,
data quality checks, and Delta Lake upserts.

\---

## Architecture

```
Databricks Scheduler (cron: 03:00 UTC daily)
        │
        ▼
┌─────────────┐    ┌──────────────────┐    ┌──────────────┐
│   Extract   │───▶│    Transform     │───▶│     Load     │
│  JDBC / API │    │  SQL + PySpark   │    │  Delta MERGE │
└─────────────┘    └──────────────────┘    └──────────────┘
        │                   │                      │
        └───────────────────▼──────────────────────┘
                    ┌──────────────┐
                    │  DQ Checks   │  (Bronze + Silver)
                    └──────────────┘
                            │
                    ┌──────────────┐
                    │   Logger     │  (JSON → stdout → Databricks)
                    └──────────────┘
                            │
                    ┌──────────────┐
                    │ Audit Table  │  pipeline\_audit (Delta)
                    └──────────────┘
```

**Medallion layers**

|Layer|Table|Description|
|-|-|-|
|Bronze|`\_ingested`|Raw data with `\_source`, `\_ingested\_at`|
|Silver|`\_cleaned`|Typed, deduped, validated|
|Gold|`main.gold.\*`|Business-ready, enriched, partitioned|

\---

## Project Structure

```
etl\_pipeline/
├── etl/
│   ├── pipeline.py        # Orchestrator — main entry point
│   ├── extractor.py       # JDBC / REST API / file sources
│   ├── transformer.py     # SQL + PySpark transform engine
│   ├── loader.py          # Delta Lake writer (append / merge)
│   ├── quality.py         # Rule-based DQ checker
│   ├── logger.py          # Structured JSON logger
│   └── error\_handler.py   # Retry decorator + custom exceptions
├── sql/
│   ├── 01\_cleanse.sql     # Bronze → Silver standardisation
│   ├── 02\_enrich.sql      # Silver → Gold business logic
│   └── 03\_audit\_report.sql # SLA / health dashboard query
├── config/
│   ├── pipeline\_config.py      # Source / target / QC config
│   └── databricks\_workflow.json # Job + cluster definition
└── tests/
    └── test\_pipeline.py   # Unit tests (mock Spark)
```

\---

## Quick Start

### 1\. Install dependencies

```bash
pip install pyspark==3.5.0 delta-spark==3.1.0 requests pytest
```

### 2\. Run tests

```bash
pytest tests/ -v
```

### 3\. Configure secrets

Store credentials in Databricks secret scopes — never in config files:

```bash
databricks secrets create-scope --scope etl-secrets
databricks secrets put --scope etl-secrets --key crm-db-password
databricks secrets put --scope etl-secrets --key orders-api-token
```

### 4\. Deploy to Databricks

```bash
# Upload code to Repos
git push origin main   # Databricks Repos auto-syncs

# Create the workflow
databricks jobs create --json @config/databricks\_workflow.json

# Or update existing
databricks jobs reset --job-id <JOB\_ID> --json @config/databricks\_workflow.json
```

### 5\. Run manually

```bash
databricks jobs run-now --job-id <JOB\_ID>
```

\---

## Configuration

Edit `config/pipeline\_config.py`:

|Key|Description|
|-|-|
|`sources`|List of extract source definitions|
|`transformations`|Ordered list of SQL / Python steps|
|`quality\_rules.bronze`|Checks run on raw extracted data|
|`quality\_rules.silver`|Checks run after cleansing|
|`target.mode`|`append` / `overwrite` / `merge`|
|`target.merge\_keys`|Primary key(s) for MERGE upserts|
|`audit\_table`|Delta table to write run metadata|

\---

## Monitoring

### Audit query

```sql
-- Run sql/03\_audit\_report.sql against your Databricks SQL warehouse
SELECT \* FROM main.etl\_ops.pipeline\_audit
ORDER BY started\_at DESC
LIMIT 50;
```

### Log fields (JSON stdout)

Every log record contains:

* `run\_id` — UUID correlating all records for one run
* `pipeline` — pipeline name
* `level` — DEBUG / INFO / WARNING / ERROR
* `timestamp` — ISO 8601 UTC
* `message` — human-readable description

### Alerts

* Email on failure: configured in `databricks\_workflow.json → email\_notifications`
* Slack: implement `etl/error\_handler.py → send\_alert()` with your webhook URL

\---

## Data Quality Rules

|Rule type|Config key|Description|
|-|-|-|
|`not\_null`|`column`|No NULL values in column|
|`unique`|`column`|No duplicate values|
|`range`|`column, min, max`|Values within numeric bounds|
|`regex`|`column, pattern`|Values match regex pattern|
|`row\_count`|`min, max`|DataFrame has expected row count|
|`custom\_sql`|`sql, threshold`|SQL count query ≤ threshold|

Severity `error` halts the pipeline; `warn` logs and continues.

\---

## Retry Behaviour

|Stage|Default retries|Backoff|
|-|-|-|
|Extract|3|5s × 2 (exp.)|
|Load|3|10s × 2 (exp.)|
|Quality|0 (never retry)|—|

\---

## Extending the Pipeline

**Add a new source**: append an entry to `config\["sources"]`.

**Add a SQL step**: create `sql/NN\_step.sql` and add it to `config\["transformations"]`.

**Add a Python transform**: implement `\_fn\_<name>` in `transformer.py` and reference `"fn": "<name>"` in config.

**Add a quality rule**: add an entry to `config\["quality\_rules"]\["bronze"]` or `\["silver"]`.



\---

## Author

**Blesson Kingsly** · [LinkedIn](https://www.linkedin.com/in/blesson-kingsly-s-125867220/)



