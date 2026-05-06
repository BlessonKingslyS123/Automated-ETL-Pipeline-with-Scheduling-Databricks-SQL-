-- sql/02_enrich.sql
-- Silver → Gold: apply business logic, lookups, aggregations

WITH base AS (
    SELECT
        *,
        -- Classify customers by lifetime value tier
        CASE
            WHEN amount >= 10000 THEN 'platinum'
            WHEN amount >= 5000  THEN 'gold'
            WHEN amount >= 1000  THEN 'silver'
            ELSE                      'bronze'
        END AS value_tier,

        -- Flag recently updated records (last 7 days)
        CASE
            WHEN updated_at >= DATEADD(day, -7, CURRENT_TIMESTAMP) THEN TRUE
            ELSE FALSE
        END AS is_recently_updated,

        -- Normalised full name
        CONCAT_WS(' ', INITCAP(first_name), INITCAP(last_name)) AS full_name,

        -- Extract email domain for segmentation
        REGEXP_EXTRACT(email, '@(.+)$', 1) AS email_domain

    FROM current
),

-- Rolling 30-day spend per customer
windowed AS (
    SELECT
        id,
        SUM(amount) OVER (
            PARTITION BY id
            ORDER BY created_at
            RANGE BETWEEN INTERVAL 30 DAYS PRECEDING AND CURRENT ROW
        ) AS rolling_30d_spend
    FROM base
)

SELECT
    b.*,
    w.rolling_30d_spend,

    -- Tag high-value customers with recent activity
    CASE
        WHEN b.value_tier IN ('gold', 'platinum') AND b.is_recently_updated THEN TRUE
        ELSE FALSE
    END AS is_priority_customer

FROM base b
JOIN windowed w ON b.id = w.id
