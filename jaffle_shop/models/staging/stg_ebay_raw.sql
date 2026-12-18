{{ config(materialized='view') }}

WITH raw_data AS (
    SELECT * FROM {{ source('raw_ebay_bronze', 'raw_ebay_listings') }}
)

SELECT
    raw_data:itemId::string AS item_id,
    raw_data:title::string AS title,
    raw_data:price.value::float AS price_value,
    raw_data:price.currency::string AS price_currency,
    raw_data:seller.username::string AS seller_username,
    raw_data:seller.feedbackPercentage::float AS seller_feedback_percentage,
    raw_data:condition::string AS condition_text,
    raw_data:conditionId::int AS condition_id,
    raw_data:scraped_category_id::string AS scraped_category_id,
    raw_data:scraped_category_name::string AS scraped_category_name,
    raw_data:buyingOptions::string AS buying_options,
    raw_data:bidCount::int AS bid_count,
    raw_data:currentBidPrice.value::float AS current_bid_price_value,
    raw_data:marketingPrice.originalPrice.value::float AS marketing_price_original_price_value,
    CASE
        WHEN raw_data:marketingPrice.discountPercentage::float < 0 THEN 0.0
        WHEN raw_data:marketingPrice.discountPercentage::float > 100 THEN 100.0
        ELSE raw_data:marketingPrice.discountPercentage::float
    END AS marketing_price_discount_percentage,
    raw_data:itemCreationDate::timestamp AS item_creation_date,
    raw_data:itemEndDate::timestamp AS item_end_date,
    raw_data:shippingOptions::string AS shipping_options_raw,
    raw_data:categories::string AS categories_raw,
    raw_data:legacyItemId::string AS legacy_item_id,
    CASE
        WHEN UPPER(TRIM(raw_data:adultOnly::string)) IN ('TRUE', '1', 'YES', 'T')
            THEN 'TRUE'
        WHEN UPPER(TRIM(raw_data:adultOnly::string)) IN ('FALSE', '0', 'NO', 'F')
            THEN 'FALSE'
        ELSE NULLIF(TRIM(raw_data:adultOnly::string), '')
    END AS adult_only,

    -- Additional discount fields
    raw_data:marketingPrice.discountAmount.value::float AS marketing_price_discount_amount_value,
    raw_data:marketingPrice.priceTreatment::string AS marketing_price_treatment,

    -- Additional seller fields
    GREATEST(COALESCE(raw_data:seller.feedbackScore::int, 0), 0)
        AS seller_feedback_score,
    raw_data:topRatedBuyingExperience::boolean AS top_rated_buying_experience,

    -- Additional shipping fields
    raw_data:itemLocation.country::string AS item_location_country,
    raw_data:itemLocation.postalCode::string AS item_location_postal_code,

    -- Marketplace
    raw_data:listingMarketplaceId::string AS listing_marketplace_id,

    -- Additional price fields
    raw_data:price.convertedFromValue::float AS price_converted_from_value,
    raw_data:price.convertedFromCurrency::string AS price_converted_from_currency,

    raw_data:currentBidPrice.currency::string AS current_bid_price_currency,
    raw_data:currentBidPrice.convertedFromValue::float
        AS current_bid_price_converted_from_value,
    raw_data:currentBidPrice.convertedFromCurrency::string
        AS current_bid_price_converted_from_currency,

    -- Product URL and identification
    raw_data:itemHref::string AS item_href,
    raw_data:itemWebUrl::string AS item_web_url,
    raw_data:epid::string AS epid,

    -- Product images
    raw_data:image.imageUrl::string AS image_url,
    raw_data:thumbnailImages::string AS thumbnail_images_raw,
    raw_data:additionalImages::string AS additional_images_raw,

    -- Category details
    raw_data:leafCategoryIds::string AS leaf_category_ids_raw,

    -- Product variations
    raw_data:itemGroupHref::string AS item_group_href,
    raw_data:itemGroupType::string AS item_group_type,

    -- Additional listing attributes
    raw_data:itemOriginDate::timestamp AS item_origin_date,
    raw_data:availableCoupons::boolean AS available_coupons,
    raw_data:priorityListing::boolean AS priority_listing,
    raw_data:priceDisplayCondition::string AS price_display_condition,
    raw_data:pickupOptions::string AS pickup_options_raw,

    source_file,
    run_id,
    loaded_at,
    load_timestamp,
    coalesce(
        to_date(
            replace(
                replace(
                    replace(
                        regexp_substr(
                            source_file,
                            'year=[0-9]{4}/month=[0-9]{2}/day=[0-9]{2}'
                        ),
                        'year=',
                        ''
                    ),
                    '/month=',
                    '-'
                ),
                '/day=',
                '-'
            )
        ),
        to_date(load_timestamp)
    ) AS load_date

FROM raw_data
QUALIFY row_number() OVER (
    PARTITION BY raw_data:itemId::string, load_date
    ORDER BY loaded_at DESC, load_timestamp DESC, source_file DESC
) = 1
