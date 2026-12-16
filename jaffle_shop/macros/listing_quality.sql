{% macro valid_ebay_listing_observation() %}
    -- Filter for valid listing observations with non-empty IDs, positive prices, and consistent dates.
    item_id is not null
    and trim(item_id) <> ''
    and price_value > 0
    and (item_end_date is null or item_creation_date <= item_end_date)
{% endmacro %}

{% macro first_listing_observation() %}
    -- Rank and keep the latest observation per item and load date to deduplicate reruns.
    row_number() over (
        partition by item_id, load_date
        order by loaded_at desc, load_timestamp desc, source_file desc
    ) = 1
{% endmacro %}