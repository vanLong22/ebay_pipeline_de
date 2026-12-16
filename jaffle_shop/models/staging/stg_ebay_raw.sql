{{ config(materialized='view') }}

with raw_data as (
    select * from {{ source('raw_ebay_bronze', 'raw_ebay_listings') }}
)

select 
    raw_data:itemId::string as item_id,
    raw_data:title::string as title,
    raw_data:price.value::float as price_value,
    raw_data:price.currency::string as price_currency,
    raw_data:seller.username::string as seller_username,
    raw_data:seller.feedbackPercentage::float as seller_feedback_percentage,
    raw_data:condition::string as condition_text,
    raw_data:conditionId::int as condition_id,
    raw_data:scraped_category_id::string as scraped_category_id,
    raw_data:scraped_category_name::string as scraped_category_name,
    raw_data:buyingOptions::string as buying_options,
    raw_data:bidCount::int as bid_count,
    raw_data:currentBidPrice.value::float as current_bid_price_value,
    raw_data:marketingPrice.originalPrice.value::float as marketing_price_original_price_value,
    CASE
        WHEN raw_data:marketingPrice.discountPercentage::float < 0 THEN 0.0
        WHEN raw_data:marketingPrice.discountPercentage::float > 100 THEN 100.0
        ELSE raw_data:marketingPrice.discountPercentage::float
    END as marketing_price_discount_percentage,
    raw_data:itemCreationDate::timestamp as item_creation_date,
    raw_data:itemEndDate::timestamp as item_end_date,
    raw_data:shippingOptions::string as shipping_options_raw,
    raw_data:categories::string as categories_raw,
    raw_data:legacyItemId::string as legacy_item_id,
    CASE
        WHEN UPPER(TRIM(raw_data:adultOnly::string)) IN ('TRUE', '1', 'YES', 'T')
            THEN 'TRUE'
        WHEN UPPER(TRIM(raw_data:adultOnly::string)) IN ('FALSE', '0', 'NO', 'F')
            THEN 'FALSE'
        ELSE NULLIF(TRIM(raw_data:adultOnly::string), '')
    END as adult_only,

    -- Additional discount fields
    raw_data:marketingPrice.discountAmount.value::float as marketing_price_discount_amount_value,
    raw_data:marketingPrice.priceTreatment::string as marketing_price_treatment,

    -- Additional seller fields
    GREATEST(COALESCE(raw_data:seller.feedbackScore::int, 0), 0)
        as seller_feedback_score,
    raw_data:topRatedBuyingExperience::boolean as top_rated_buying_experience,

    -- Additional shipping fields
    raw_data:itemLocation.country::string as item_location_country,
    raw_data:itemLocation.postalCode::string as item_location_postal_code,

    -- Marketplace
    raw_data:listingMarketplaceId::string as listing_marketplace_id,

    -- Additional price fields
    raw_data:price.convertedFromValue::float as price_converted_from_value,
    raw_data:price.convertedFromCurrency::string as price_converted_from_currency,

    raw_data:currentBidPrice.currency::string as current_bid_price_currency,
    raw_data:currentBidPrice.convertedFromValue::float
        as current_bid_price_converted_from_value,
    raw_data:currentBidPrice.convertedFromCurrency::string
        as current_bid_price_converted_from_currency,

    -- Product URL and identification
    raw_data:itemHref::string as item_href,
    raw_data:itemWebUrl::string as item_web_url,
    raw_data:epid::string as epid,

    -- Product images
    raw_data:image.imageUrl::string as image_url,
    raw_data:thumbnailImages::string as thumbnail_images_raw,
    raw_data:additionalImages::string as additional_images_raw,

    -- Category details
    raw_data:leafCategoryIds::string as leaf_category_ids_raw,

    -- Product variations
    raw_data:itemGroupHref::string as item_group_href,
    raw_data:itemGroupType::string as item_group_type,

    -- Additional listing attributes
    raw_data:itemOriginDate::timestamp as item_origin_date,
    raw_data:availableCoupons::boolean as available_coupons,
    raw_data:priorityListing::boolean as priority_listing,
    raw_data:priceDisplayCondition::string as price_display_condition,
    raw_data:pickupOptions::string as pickup_options_raw,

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
    ) as load_date

from raw_data
qualify row_number() over (
    partition by raw_data:itemId::string, load_date
    order by loaded_at desc, load_timestamp desc, source_file desc
) = 1