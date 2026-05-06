-- sql/01_cleanse.sql
-- Bronze → Silver: standardise types, trim strings, resolve nulls
-- Placeholder {{run_date}} is injected by DataTransformer

SELECT
    CAST(id             AS BIGINT)                        AS id,
    TRIM(LOWER(email))                                    AS email,
    TRIM(first_name)                                      AS first_name,
    TRIM(last_name)                                       AS last_name,
    CAST(amount         AS DECIMAL(18, 4))                AS amount,
    COALESCE(status, 'unknown')                           AS status,
    CAST(created_at     AS TIMESTAMP)                     AS created_at,
    CAST(updated_at     AS TIMESTAMP)                     AS updated_at,

    -- Derived audit columns
    '{{run_date}}'                                        AS etl_run_date,
    _source,
    _ingested_at

FROM current

WHERE
    -- Drop completely empty rows
    id IS NOT NULL
    -- Exclude test/synthetic records
    AND LOWER(email) NOT LIKE '%@example.com'
    AND LOWER(email) NOT LIKE '%@test.%'
