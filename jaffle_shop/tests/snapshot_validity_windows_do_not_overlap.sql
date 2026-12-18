{{ config(severity='error', tags=['snapshot_test']) }}

WITH validity_windows AS (
    SELECT
        item_id,
        dbt_valid_from,
        dbt_valid_to,
        lead(dbt_valid_from) OVER (
            PARTITION BY item_id
            ORDER BY dbt_valid_from
        ) AS next_valid_from
    FROM {{ ref('ebay_listing_snapshot') }}
)
SELECT *
FROM validity_windows
WHERE next_valid_from IS NOT null
  AND (dbt_valid_to IS null OR dbt_valid_to > next_valid_from)
