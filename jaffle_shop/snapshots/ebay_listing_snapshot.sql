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

WITH current_observations AS (
    SELECT *
    FROM {{ ref('ebay_data_cleaned') }}
    WHERE load_date = TO_DATE('{{ snapshot_date }}')
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY item_id
        ORDER BY loaded_at DESC, load_timestamp DESC, source_file DESC
    ) = 1
),
last_prior_observation AS (
    SELECT *
    FROM {{ ref('ebay_data_cleaned') }}
    WHERE load_date < TO_DATE('{{ snapshot_date }}')
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY item_id
        ORDER BY load_date DESC, loaded_at DESC, source_file DESC
    ) = 1
),
missing_observations AS (
    SELECT
        previous_row.item_id,
        previous_row.title,
        previous_row.legacy_item_id,
        previous_row.price_value,
        previous_row.price_currency,
        previous_row.price_converted_from_value,
        previous_row.price_converted_from_currency,
        previous_row.seller_username,
        previous_row.seller_feedback_percentage,
        previous_row.seller_feedback_score,
        previous_row.top_rated_buying_experience,
        previous_row.condition_text,
        previous_row.condition_id,
        previous_row.scraped_category_id,
        previous_row.scraped_category_name,
        previous_row.leaf_category_ids_raw,
        previous_row.categories_raw,
        previous_row.buying_options,
        previous_row.bid_count,
        previous_row.current_bid_price_value,
        previous_row.current_bid_price_currency,
        previous_row.current_bid_price_converted_from_value,
        previous_row.current_bid_price_converted_from_currency,
        previous_row.marketing_price_original_price_value,
        previous_row.marketing_price_discount_amount_value,
        previous_row.marketing_price_treatment,
        previous_row.marketing_price_discount_percentage,
        previous_row.expected_clean_price,
        previous_row.shipping_options_raw,
        previous_row.item_location_country,
        previous_row.item_location_postal_code,
        previous_row.pickup_options_raw,
        previous_row.is_adult_only,
        previous_row.available_coupons,
        previous_row.priority_listing,
        previous_row.price_display_condition,
        previous_row.item_origin_date,
        previous_row.item_creation_date,
        previous_row.item_end_date,
        previous_row.source_file,
        '{{ var("run_id", "snapshot") }}' AS run_id,
        CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS loaded_at,
        CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS load_timestamp,
        TO_DATE('{{ snapshot_date }}') AS load_date,
        FALSE AS is_present,
        'NOT_OBSERVED' AS listing_status,
        previous_row.silver_cleansed_at
    FROM last_prior_observation AS previous_row
    LEFT JOIN current_observations AS curr
        ON previous_row.item_id = curr.item_id
    WHERE curr.item_id IS NULL
    {% if var("full_reconciliation", false) %}
    {% else %}
      AND 1 = 0
    {% endif %}
),
snapshot_source AS (
    SELECT * FROM current_observations
    UNION ALL
    SELECT * FROM missing_observations
)
SELECT * FROM snapshot_source

{% endsnapshot %}
