{{ config(severity='error', tags=['silver_fixture']) }}

WITH valid_observations AS (
    SELECT *
    FROM {{ ref('invalid_listing_rows') }}
    WHERE {{ valid_ebay_listing_observation() }}
    QUALIFY {{ first_listing_observation() }}
),
scenario_counts AS (
    SELECT
        coalesce(count_if(scenario = 'negative_price'), 0) AS negative_price_rows,
        coalesce(count_if(scenario = 'null_key'), 0) AS null_key_rows,
        coalesce(count_if(scenario = 'duplicate_key'), 0) AS duplicate_key_rows
    FROM valid_observations
)
SELECT *
FROM scenario_counts
WHERE negative_price_rows <> 0
   OR null_key_rows <> 0
   OR duplicate_key_rows <> 1
