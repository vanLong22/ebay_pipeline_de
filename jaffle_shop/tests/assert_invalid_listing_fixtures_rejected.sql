{{ config(severity='error', tags=['silver_fixture']) }}

with valid_observations as (
    select *
    from {{ ref('invalid_listing_rows') }}
    where {{ valid_ebay_listing_observation() }}
    qualify {{ first_listing_observation() }}
),
scenario_counts as (
    select
        coalesce(count_if(scenario = 'negative_price'), 0) as negative_price_rows,
        coalesce(count_if(scenario = 'null_key'), 0) as null_key_rows,
        coalesce(count_if(scenario = 'duplicate_key'), 0) as duplicate_key_rows
    from valid_observations
)
select *
from scenario_counts
where negative_price_rows <> 0
   or null_key_rows <> 0
   or duplicate_key_rows <> 1
