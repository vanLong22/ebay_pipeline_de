{{ config(severity='error', tags=['snapshot_test']) }}

with known_listings as (
    select distinct item_id
    from {{ ref('ebay_data_cleaned') }}
),
current_snapshot_rows as (
    select
        item_id,
        coalesce(count_if(dbt_valid_to is null), 0) as current_row_count
    from {{ ref('ebay_listing_snapshot') }}
    group by item_id
)
select
    known.item_id,
    coalesce(snapshot.current_row_count, 0) as current_row_count
from known_listings as known
left join current_snapshot_rows as snapshot
    on known.item_id = snapshot.item_id
where coalesce(snapshot.current_row_count, 0) <> 1
