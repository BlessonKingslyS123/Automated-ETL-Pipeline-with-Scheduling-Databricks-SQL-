-- sql/03_audit_report.sql
-- Operational dashboard query — run against the pipeline_audit Delta table
-- Returns last-7-days run history with SLA status

WITH run_stats AS (
    SELECT
        run_id,
        pipeline,
        status,
        started_at,
        finished_at,

        -- Duration in minutes
        ROUND(
            (UNIX_TIMESTAMP(finished_at) - UNIX_TIMESTAMP(started_at)) / 60.0,
            2
        )                                               AS duration_minutes,

        rows_extracted,
        rows_loaded,

        -- Load ratio (should be close to 1.0; low ratio = DQ rejections)
        CASE
            WHEN rows_extracted > 0
            THEN ROUND(rows_loaded / rows_extracted, 4)
            ELSE NULL
        END                                             AS load_ratio,

        errors

    FROM pipeline_audit
    WHERE DATE(started_at) >= DATEADD(day, -7, CURRENT_DATE)
),

-- SLA: flag any run that took more than 60 minutes
sla_check AS (
    SELECT
        *,
        CASE
            WHEN duration_minutes > 60 THEN 'BREACH'
            WHEN duration_minutes > 45 THEN 'WARNING'
            ELSE 'OK'
        END                                             AS sla_status
    FROM run_stats
)

SELECT
    pipeline,
    COUNT(*)                                            AS total_runs,
    SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END) AS successes,
    SUM(CASE WHEN status = 'FAILED'  THEN 1 ELSE 0 END) AS failures,
    ROUND(AVG(duration_minutes), 2)                     AS avg_duration_min,
    MAX(duration_minutes)                               AS max_duration_min,
    SUM(rows_loaded)                                    AS total_rows_loaded,
    SUM(CASE WHEN sla_status = 'BREACH' THEN 1 ELSE 0 END) AS sla_breaches,

    -- Most recent run
    MAX(started_at)                                     AS last_run_at,
    MAX_BY(status, started_at)                          AS last_run_status

FROM sla_check
GROUP BY pipeline
ORDER BY last_run_at DESC
