{{
    config(
        materialized = 'incremental',
        unique_key = ['item_id', 'load_date'],
        incremental_strategy = 'merge',
        on_schema_change = 'fail'
    )
}}

WITH source_staging AS (
    SELECT * FROM {{ ref('stg_ebay_raw') }}
    
    {% if is_incremental() %}
    WHERE load_date >= DATEADD(
        day,
        -{{ var('lookback_days', 3) }},
        TO_DATE('{{ var("start_date", run_started_at.strftime("%Y-%m-%d")) }}')
    )
      AND load_date <= TO_DATE(
        '{{ var("end_date", run_started_at.strftime("%Y-%m-%d")) }}'
    )
    {% endif %}

    QUALIFY {{ first_listing_observation() }}
),

cleaned_base AS (
    SELECT 
        item_id, 
        title, 
        legacy_item_id,
        
        price_value,
        price_currency,
        price_converted_from_value,
        price_converted_from_currency,

        seller_username,
        seller_feedback_percentage,
        
        -- 1. Sửa lỗi feedback âm hoặc NULL thành 0 an toàn
        GREATEST(COALESCE(seller_feedback_score, 0), 0) AS seller_feedback_score,
        top_rated_buying_experience,

        condition_text,
        condition_id,
        scraped_category_id,
        scraped_category_name,
        leaf_category_ids_raw, 
        categories_raw,

        buying_options,
        bid_count,
        current_bid_price_value,
        current_bid_price_currency,
        current_bid_price_converted_from_value,
        current_bid_price_converted_from_currency,

        marketing_price_original_price_value,
        marketing_price_discount_amount_value,
        marketing_price_treatment,

        -- 2. Xử lý giảm giá vượt ngưỡng (0% đến 100%)
        CASE 
            WHEN marketing_price_discount_percentage < 0 THEN 0.0
            WHEN marketing_price_discount_percentage > 100 THEN 100.0
            ELSE COALESCE(marketing_price_discount_percentage, 0.0)
        END AS marketing_price_discount_percentage,

        -- 3. Chuẩn hóa giá bán chuẩn 
        CASE 
            WHEN marketing_price_original_price_value IS NOT NULL 
                 AND marketing_price_original_price_value > price_value
                 AND marketing_price_discount_percentage > 0
            THEN ROUND(marketing_price_original_price_value * (1 - marketing_price_discount_percentage / 100), 2)
            ELSE price_value
        END AS expected_clean_price,

        -- 4. Xử lý chống thiếu hụt thông tin vận chuyển 
        COALESCE(NULLIF(TRIM(shipping_options_raw), ''), '[]') AS shipping_options_raw,

        item_location_country,
        item_location_postal_code,
        pickup_options_raw,

        -- 5. Chuẩn hóa cột boolean adult_only (Chống lệch giá trị TRUE/1/YES)
        CASE 
            WHEN UPPER(TRIM(adult_only)) IN ('TRUE', '1', 'YES', 'T') THEN TRUE
            ELSE FALSE 
        END AS is_adult_only,

        -- Chuẩn hóa các cờ boolean khác
        COALESCE(available_coupons, FALSE) AS available_coupons,
        COALESCE(priority_listing, FALSE) AS priority_listing,
        price_display_condition,

        item_origin_date,
        item_creation_date,
        item_end_date,
        source_file,
        run_id,
        loaded_at,
        load_timestamp,
        load_date,
        TRUE AS is_present,
        CASE
            WHEN item_end_date IS NOT NULL
                 AND TO_DATE(item_end_date) < load_date
            THEN 'ENDED'
            ELSE 'ACTIVE'
        END AS listing_status,
        CURRENT_TIMESTAMP() AS silver_cleansed_at

    FROM source_staging
    WHERE {{ valid_ebay_listing_observation() }}
)

SELECT * FROM cleaned_base