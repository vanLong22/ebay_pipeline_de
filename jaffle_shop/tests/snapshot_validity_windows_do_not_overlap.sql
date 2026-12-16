{{ config(severity='error', tags=['snapshot_test']) }}

with validity_windows as (
    select
        item_id,
        dbt_valid_from,
        dbt_valid_to,
        lead(dbt_valid_from) over (
            partition by item_id
            order by dbt_valid_from
        ) as next_valid_from
    from {{ ref('ebay_listing_snapshot') }}
)
select *
from validity_windows
where next_valid_from is not null
  and (dbt_valid_to is null or dbt_valid_to > next_valid_from)
