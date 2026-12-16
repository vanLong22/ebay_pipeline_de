{{
    config(
        materialized='incremental',
        unique_key='listing_key',
        incremental_strategy='merge',
        on_schema_change='fail'
    )
}}

WITH source_data AS (
    SELECT 
        item_id,
        scraped_category_id,
        condition_id,
        seller_username,
        item_creation_date,
        load_date,
        loaded_at,
        dbt_valid_from,
        dbt_valid_to,
        price_value,
        listing_status,
        is_present,
        marketing_price_original_price_value,
        marketing_price_discount_percentage
    FROM {{ ref('ebay_listing_snapshot') }}
    {% if is_incremental() %}
    WHERE load_date BETWEEN DATEADD(
        day,
        -{{ var('lookback_days', 3) }},
        TO_DATE('{{ var("start_date", run_started_at.strftime("%Y-%m-%d")) }}')
    ) AND TO_DATE(
        '{{ var("end_date", run_started_at.strftime("%Y-%m-%d")) }}'
    )
       OR (
        dbt_valid_to IS NOT NULL
        AND TO_DATE(dbt_valid_to) BETWEEN DATEADD(
                day,
                -{{ var('lookback_days', 3) }},
                TO_DATE('{{ var("start_date", run_started_at.strftime("%Y-%m-%d")) }}')
            ) AND TO_DATE(
                '{{ var("end_date", run_started_at.strftime("%Y-%m-%d")) }}'
            )
    )
    {% endif %}
)

SELECT
    -- Khóa định danh dòng duy nhất
    HASH(s.item_id, s.dbt_valid_from) AS listing_key,
    s.item_id,
    
    -- Khóa ngoại trỏ tới các bảng Dim
    HASH(s.scraped_category_id)             AS category_key,
    HASH(COALESCE(s.condition_id, -1))      AS condition_key,
    HASH(s.seller_username)                 AS seller_key,
    
    -- Khóa thời gian (Date Keys dạng YYYYMMDD)
    COALESCE(TO_NUMBER(TO_CHAR(TO_DATE(s.item_creation_date), 'YYYYMMDD')), 19700101) AS creation_date_key,
    TO_NUMBER(TO_CHAR(TO_DATE(s.dbt_valid_from), 'YYYYMMDD')) AS snapshot_date_key,

    -- Các chỉ số đo lường (Measures)
    s.price_value AS price,
    s.marketing_price_original_price_value AS original_price,
    s.marketing_price_discount_percentage AS discount_pct,
    s.listing_status,
    s.is_present,
    s.dbt_valid_from AS valid_from,
    s.dbt_valid_to AS valid_to,
    s.loaded_at,
    
    -- Cờ tính toán giảm giá
    CASE 
        WHEN s.marketing_price_discount_percentage > 0 THEN TRUE 
        ELSE FALSE 
    END AS is_discounted

FROM source_data s
WHERE s.item_id IS NOT NULL