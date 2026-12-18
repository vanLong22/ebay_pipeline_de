{{ config(severity='error', tags=['snapshot_test']) }}

WITH known_listings AS (
    SELECT DISTINCT item_id
    FROM {{ ref('ebay_data_cleaned') }}
),
current_snapshot_rows AS (
    SELECT
        item_id,
        coalesce(count_if(dbt_valid_to IS null), 0) AS current_row_count
    FROM {{ ref('ebay_listing_snapshot') }}
    GROUP BY item_id
)
SELECT
    known.item_id,
    coalesce(snapshot.current_row_count, 0) AS current_row_count
FROM known_listings AS known
LEFT JOIN current_snapshot_rows AS snapshot
    ON known.item_id = snapshot.item_id
WHERE coalesce(snapshot.current_row_count, 0) <> 1
