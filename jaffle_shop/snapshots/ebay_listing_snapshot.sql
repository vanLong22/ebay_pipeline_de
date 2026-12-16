{% snapshot ebay_listing_snapshot %}

{% set raw_date = var("snapshot_date", none) or var("end_date", none) %}
{% set snapshot_date = raw_date if raw_date else run_started_at.strftime("%Y-%m-%d") %}

{{
    config(
        target_schema='SILVER',
        unique_key='item_id',
        strategy='check',
        check_cols=['price_value', 'listing_status', 'is_present']
    )
}}

with current_observations as (
    select *
    from {{ ref('ebay_data_cleaned') }}
    where load_date = to_date('{{ snapshot_date }}')
    qualify row_number() over (
        partition by item_id
        order by loaded_at desc, load_timestamp desc, source_file desc
    ) = 1
),
last_prior_observation as (
    select *
    from {{ ref('ebay_data_cleaned') }}
    where load_date < to_date('{{ snapshot_date }}')
    qualify row_number() over (
        partition by item_id
        order by load_date desc, loaded_at desc, source_file desc
    ) = 1
),
missing_observations as (
    select prior.* replace (
        'NOT_OBSERVED' as listing_status,
        false as is_present,
        to_date('{{ snapshot_date }}') as load_date,
        '{{ var("run_id", "snapshot") }}' as run_id,
        current_timestamp()::timestamp_ntz as loaded_at,
        current_timestamp()::timestamp_ntz as load_timestamp
    )
    from last_prior_observation as prior
    left join current_observations as curr
        on prior.item_id = curr.item_id
    where curr.item_id is null
),
snapshot_source as (
    select * from current_observations
    union all
    select * from missing_observations
)
select * from snapshot_source

{% endsnapshot %}
